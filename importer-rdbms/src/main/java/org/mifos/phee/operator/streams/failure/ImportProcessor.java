package org.mifos.phee.operator.streams.failure;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.mifos.phee.operator.config.properties.ImportFailureProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Imports each record, and decides what a failure means (PHEE-554). A failed record was logged and skipped, so a
 * one-minute MySQL restart lost every record of that minute, and a record that could never import left no trace.
 * <ul>
 * <li>Transient (the database): the same record is retried in place, the wait doubling up to a limit, so order is
 * kept. Past {@code inPlaceRetryLimit} it throws {@link ImportStalledException}, the thread is replaced, and the
 * record is retried again from the last committed offset. Nothing is skipped.</li>
 * <li>Permanent (the record): it is forwarded, unchanged and under its own key, with headers saying why, to the
 * dead-letter sink. Streams commits the offset only once that write is acknowledged.</li>
 * </ul>
 * The processor forwards only dead letters; an imported record goes no further.
 */
public class ImportProcessor implements Processor<String, String, String, String> {

    /** Imports one record in its own transaction; fills in the tenant and BPMN once it has read them. */
    @FunctionalInterface
    public interface RecordImport {

        void importRecord(String key, String value, ImportDetails details) throws Exception;
    }

    /** Waits between attempts; a test passes one that doesn't. */
    @FunctionalInterface
    public interface Sleeper {

        void sleep(Duration duration) throws InterruptedException;
    }

    /** What the import learnt about the record before it failed, for the dead-letter headers. */
    public static final class ImportDetails {

        private String tenant;
        private String bpmn;

        public void tenant(String tenant) {
            this.tenant = tenant;
        }

        public void bpmn(String bpmn) {
            this.bpmn = bpmn;
        }
    }

    public static final String SOURCE_TOPIC = "dlq-source-topic";
    public static final String SOURCE_PARTITION = "dlq-source-partition";
    public static final String SOURCE_OFFSET = "dlq-source-offset";
    public static final String TENANT = "dlq-tenant";
    public static final String BPMN = "dlq-bpmn";
    public static final String EXCEPTION = "dlq-exception";
    public static final String FAILED_AT = "dlq-failed-at";
    public static final String IMPORTER_VERSION = "dlq-importer-version";
    public static final String REPLAY_COUNT = "replay-count";

    private static final Logger logger = LoggerFactory.getLogger(ImportProcessor.class);

    private final RecordImport recordImport;
    private final ImportFailureProperties properties;
    private final ImportRetryState state;
    private final Clock clock;
    private final Sleeper sleeper;
    private final String importerVersion;
    private ProcessorContext<String, String> context;

    public ImportProcessor(RecordImport recordImport, ImportFailureProperties properties, ImportRetryState state, Clock clock,
            Sleeper sleeper, String importerVersion) {
        this.recordImport = recordImport;
        this.properties = properties;
        this.state = state;
        this.clock = clock;
        this.sleeper = sleeper;
        this.importerVersion = importerVersion == null ? "unknown" : importerVersion;
    }

    @Override
    public void init(ProcessorContext<String, String> context) {
        this.context = context;
    }

    @Override
    public void process(Record<String, String> record) {
        if (record.value() == null) {
            logger.warn("skipping processing, null record for key: {}", record.key());
            return;
        }
        Instant started = clock.instant();
        Duration backoff = properties.initialBackoff();
        int attempt = 0;
        while (true) {
            ImportDetails details = new ImportDetails();
            try {
                recordImport.importRecord(record.key(), record.value(), details);
                state.imported();
                return;
            } catch (Exception e) {
                if (!ImportFailures.isTransient(e)) {
                    deadLetter(record, details, e);
                    return;
                }
                attempt++;
                state.retrying();
                // the key (partition-position) finds the record on the topic; the record carries payer and payee
                // identifiers, so it isn't logged
                logger.warn("record {} (tenant {}) failed to import on attempt {}: {}; retrying in {}", record.key(), details.tenant,
                        attempt, ImportFailures.describe(e), backoff);
                if (Duration.between(started, clock.instant()).plus(backoff).compareTo(properties.inPlaceRetryLimit()) > 0) {
                    throw new ImportStalledException(record.key(), attempt, e);
                }
                try {
                    sleeper.sleep(backoff);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new ImportStalledException(record.key(), attempt, e);
                }
                backoff = backoff.multipliedBy(2).compareTo(properties.maxBackoff()) > 0 ? properties.maxBackoff() : backoff.multipliedBy(2);
            }
        }
    }

    private void deadLetter(Record<String, String> record, ImportDetails details, Exception failure) {
        Headers headers = new RecordHeaders();
        RecordMetadata source = context.recordMetadata().orElse(null);
        if (source != null) {
            add(headers, SOURCE_TOPIC, source.topic());
            add(headers, SOURCE_PARTITION, String.valueOf(source.partition()));
            add(headers, SOURCE_OFFSET, String.valueOf(source.offset()));
        }
        add(headers, TENANT, details.tenant);
        add(headers, BPMN, details.bpmn);
        add(headers, EXCEPTION, ImportFailures.describe(failure));
        add(headers, FAILED_AT, String.valueOf(clock.millis()));
        add(headers, IMPORTER_VERSION, importerVersion);
        boolean replayed = source != null && properties.retryTopic().equals(source.topic());
        add(headers, REPLAY_COUNT, String.valueOf(replayCount(record.headers()) + (replayed ? 1 : 0)));

        state.deadLettered();
        logger.error("record {} (tenant {}, bpmn {}) can't be imported: {}; sent to {}", record.key(), details.tenant, details.bpmn,
                ImportFailures.describe(failure), properties.deadLetterTopic(), failure);
        context.forward(record.withHeaders(headers));
    }

    static int replayCount(Headers headers) {
        Header header = headers == null ? null : headers.lastHeader(REPLAY_COUNT);
        if (header == null || header.value() == null) {
            return 0;
        }
        try {
            return Integer.parseInt(new String(header.value(), StandardCharsets.UTF_8).trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static void add(Headers headers, String name, String value) {
        if (value != null) {
            // the replay script reads headers as name:value pairs separated by commas: keep both out of the values
            headers.add(name, value.replace(',', ';').replace(':', '.').getBytes(StandardCharsets.UTF_8));
        }
    }
}
