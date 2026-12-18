package org.mifos.phee.operator.streams.failure;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.sql.SQLTransientConnectionException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.errors.StreamsException;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.test.TestRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.config.properties.ImportFailureProperties;

/** PHEE-554: a transient failure is retried in place, a permanent one is dead-lettered, and nothing is skipped. */
class ImportProcessorTest {

    private static final ImportFailureProperties PROPERTIES = new ImportFailureProperties("retry", "dlq", Duration.ofSeconds(1),
            Duration.ofSeconds(30), Duration.ofMinutes(4), Duration.ofMinutes(2), Duration.ofDays(30), 1);

    private final MovingClock clock = new MovingClock();
    private final List<Duration> sleeps = new ArrayList<>();
    private final List<String> imported = new ArrayList<>();
    private final Deque<Exception> failures = new ArrayDeque<>();
    private final ImportRetryState state = new ImportRetryState(clock);
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> zeebeExport;
    private TestInputTopic<String, String> retry;
    private TestOutputTopic<String, String> deadLetters;

    @BeforeEach
    void setUp() {
        StreamsBuilder builder = new StreamsBuilder();
        builder.stream(List.of("zeebe-export", "retry"), Consumed.with(Serdes.String(), Serdes.String()))
                .process(() -> new ImportProcessor((key, value, details) -> {
                    details.tenant("greenbank");
                    details.bpmn("PayerFundTransfer");
                    Exception failure = failures.poll();
                    if (failure != null) {
                        throw failure;
                    }
                    imported.add(key);
                }, PROPERTIES, state, clock, duration -> {
                    sleeps.add(duration);
                    clock.advance(duration);
                }, "1.2.3")).to("dlq", Produced.with(Serdes.String(), Serdes.String()));
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "importer-test");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        driver = new TopologyTestDriver(builder.build(), config);
        zeebeExport = driver.createInputTopic("zeebe-export", Serdes.String().serializer(), Serdes.String().serializer());
        retry = driver.createInputTopic("retry", Serdes.String().serializer(), Serdes.String().serializer());
        deadLetters = driver.createOutputTopic("dlq", Serdes.String().deserializer(), Serdes.String().deserializer());
    }

    @AfterEach
    void tearDown() {
        driver.close();
    }

    @Test
    void aTransientFailureIsRetriedWithAGrowingWaitUntilItImports() {
        failures.add(new SQLTransientConnectionException("down"));
        failures.add(new SQLTransientConnectionException("down"));

        zeebeExport.pipeInput("1-10", "{}");
        zeebeExport.pipeInput("1-11", "{}");

        assertEquals(List.of("1-10", "1-11"), imported, "in order, none skipped");
        assertEquals(List.of(Duration.ofSeconds(1), Duration.ofSeconds(2)), sleeps);
        assertTrue(deadLetters.isEmpty());
        assertEquals(2, state.retries());
        assertEquals(Duration.ZERO, state.retryingFor());
    }

    @Test
    void theWaitStopsGrowingAtTheMaximum() {
        for (int i = 0; i < 7; i++) {
            failures.add(new SQLTransientConnectionException("down"));
        }

        zeebeExport.pipeInput("1-10", "{}");

        assertEquals(List.of(1L, 2L, 4L, 8L, 16L, 30L, 30L), sleeps.stream().map(Duration::toSeconds).toList());
        assertEquals(List.of("1-10"), imported);
    }

    @Test
    void pastTheInPlaceLimitTheThreadIsGivenUpNotTheRecord() {
        for (int i = 0; i < 100; i++) {
            failures.add(new SQLTransientConnectionException("down"));
        }

        StreamsException thrown = assertThrows(StreamsException.class, () -> zeebeExport.pipeInput("1-10", "{}"));

        assertTrue(causedByStall(thrown), "thrown: " + thrown);
        assertTrue(imported.isEmpty());
        assertTrue(deadLetters.isEmpty(), "a transient failure is never dead-lettered");
        assertTrue(state.retryingFor().compareTo(Duration.ofMinutes(3)) > 0, "the wait is still reported: " + state.retryingFor());
    }

    @Test
    void aPermanentFailureIsDeadLetteredUnchangedWithWhyAndTheNextRecordImports() {
        failures.add(new IllegalStateException("No database is configured for tenant nobank"));

        zeebeExport.pipeInput("1-10", "{\"payee\":\"secret\"}");
        zeebeExport.pipeInput("1-11", "{}");

        TestRecord<String, String> deadLetter = deadLetters.readRecord();
        assertEquals("1-10", deadLetter.key());
        assertEquals("{\"payee\":\"secret\"}", deadLetter.value());
        Headers headers = deadLetter.headers();
        assertEquals("zeebe-export", header(headers, ImportProcessor.SOURCE_TOPIC));
        assertEquals("0", header(headers, ImportProcessor.SOURCE_PARTITION));
        assertEquals("0", header(headers, ImportProcessor.SOURCE_OFFSET));
        assertEquals("greenbank", header(headers, ImportProcessor.TENANT));
        assertEquals("PayerFundTransfer", header(headers, ImportProcessor.BPMN));
        assertEquals("IllegalStateException", header(headers, ImportProcessor.EXCEPTION));
        assertEquals("1.2.3", header(headers, ImportProcessor.IMPORTER_VERSION));
        assertEquals("0", header(headers, ImportProcessor.REPLAY_COUNT));
        assertEquals(String.valueOf(clock.millis()), header(headers, ImportProcessor.FAILED_AT));
        assertEquals(List.of("1-11"), imported);
        assertEquals(1, state.deadLetteredCount());
        assertTrue(sleeps.isEmpty(), "a permanent failure isn't retried");
    }

    @Test
    void aReplayedRecordThatFailsAgainGoesBackWithItsReplayCountRaised() {
        failures.add(new IllegalStateException("still broken"));
        RecordHeaders replayed = new RecordHeaders();
        replayed.add(ImportProcessor.REPLAY_COUNT, "1".getBytes(StandardCharsets.UTF_8));

        retry.pipeInput(new TestRecord<>("1-10", "{}", replayed));

        TestRecord<String, String> deadLetter = deadLetters.readRecord();
        assertEquals("2", header(deadLetter.headers(), ImportProcessor.REPLAY_COUNT));
        assertEquals("retry", header(deadLetter.headers(), ImportProcessor.SOURCE_TOPIC));
    }

    @Test
    void aReplayedRecordThatImportsIsImported() {
        retry.pipeInput("1-10", "{}");

        assertEquals(List.of("1-10"), imported);
        assertTrue(deadLetters.isEmpty());
    }

    private static boolean causedByStall(Throwable thrown) {
        for (Throwable t = thrown; t != null; t = t.getCause()) {
            if (t instanceof ImportStalledException) {
                return true;
            }
        }
        return false;
    }

    private static String header(Headers headers, String name) {
        return headers.lastHeader(name) == null ? null : new String(headers.lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private static final class MovingClock extends Clock {

        private Instant now = Instant.parse("2026-12-16T10:00:00Z");

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
