package org.mifos.phee.operator.streams;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.jayway.jsonpath.DocumentContext;
import org.mifos.phee.operator.config.TransferTransformerConfig;
import org.mifos.phee.operator.entity.batch.BatchRepository;
import org.mifos.phee.operator.entity.outboundmessages.OutboundMessagesRepository;
import org.mifos.phee.operator.entity.task.Task;
import org.mifos.phee.operator.entity.task.TaskRepository;
import org.mifos.phee.operator.entity.tenant.ThreadLocalContextUtil;
import org.mifos.phee.operator.entity.transactionrequest.TransactionRequestRepository;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.mifos.phee.operator.entity.variable.Variable;
import org.mifos.phee.operator.entity.variable.VariableRepository;
import org.mifos.phee.operator.importer.JsonPathReader;
import org.mifos.phee.operator.tenants.TenantsService;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.mifos.phee.operator.config.properties.ImportFailureProperties;
import org.mifos.phee.operator.streams.failure.ImportProcessor;
import org.mifos.phee.operator.streams.failure.ImportRetryState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.mifos.phee.operator.config.properties.ImporterKafkaProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.util.Pair;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;


@Service
public class StreamsSetup {
    private final Logger logger = LoggerFactory.getLogger(this.getClass());
    private static final Serde<String> STRING_SERDE = Serdes.String();

    @Autowired
    private ImporterKafkaProperties importerKafkaProperties;



    @Autowired
    private StreamsBuilder streamsBuilder;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    TransferTransformerConfig transferTransformerConfig;

    @Autowired
    TransferRepository transferRepository;

    @Autowired
    TransactionRequestRepository transactionRequestRepository;

    @Autowired
    BatchRepository batchRepository;

    @Autowired
    OutboundMessagesRepository outboundMessagesRepository;

    @Autowired
    TenantsService tenantsService;

    @Autowired
    RecordParser recordParser;

    @Autowired
    VariableRepository variableRepository;

    @Autowired
    TaskRepository taskRepository;

    @Autowired
    ImportFailureProperties importFailureProperties;

    @Autowired
    ImportRetryState importRetryState;


    @PostConstruct
    public void setup() {
        logger.info("setting up kafka streams on topics `{}` and `{}`, dead letters to `{}`", importerKafkaProperties.topic(),
                importFailureProperties.retryTopic(), importFailureProperties.deadLetterTopic());
        // One record at a time, in the topic's order (#28). The records were grouped into session windows by key, but
        // the exporter keys each record by its partition and position, so every window held one record and the
        // grouping aggregated nothing. Its grace period of zero also dropped any record whose timestamp was more than
        // the window's gap behind the stream (an expired window); such a record is imported now. PHEE-525 handles a
        // record that arrives twice or late.
        // PHEE-554: a failed record is no longer skipped. ImportProcessor retries a transient failure until the
        // database is back, and forwards a record that can never import to the dead-letter topic. Replayed dead
        // letters come back through the retry topic, so other consumers of zeebe-export never see them twice.
        String version = StreamsSetup.class.getPackage().getImplementationVersion();
        streamsBuilder.stream(List.of(importerKafkaProperties.topic(), importFailureProperties.retryTopic()),
                        Consumed.with(STRING_SERDE, STRING_SERDE))
                .process(() -> new ImportProcessor(this::importRecord, importFailureProperties, importRetryState, Clock.systemUTC(),
                        duration -> Thread.sleep(duration.toMillis()), version))
                .to(importFailureProperties.deadLetterTopic(), Produced.with(STRING_SERDE, STRING_SERDE));
    }

    /**
     * Imports one record in its own transaction. A failure is thrown, for {@link ImportProcessor} to retry or
     * dead-letter; nothing is caught and skipped here.
     */
    public void importRecord(String key, String record, ImportProcessor.ImportDetails details) {
        try {
            // parsing is part of the import: a record that isn't JSON is a failure like any other, and is dead-lettered
            DocumentContext sample = JsonPathReader.parse(record);
            Pair<String, String> bpmnAndTenant = retrieveTenant(sample);
            String bpmn = bpmnAndTenant.getFirst();
            String tenantName = bpmnAndTenant.getSecond();
            details.bpmn(bpmn);
            details.tenant(tenantName);
            logger.trace("resolving tenant server connection for tenant: {}", tenantName);
            DataSource tenant = tenantsService.getTenantDataSource(tenantName);
            if (tenant == null) {
                throw new IllegalStateException("No database is configured for tenant " + tenantName);
            }
            ThreadLocalContextUtil.setTenant(tenant);
            ThreadLocalContextUtil.setTenantName(tenantName);

            Optional<TransferTransformerConfig.Flow> config = transferTransformerConfig.findFlow(bpmn);
            if (config.isEmpty()) {
                logger.warn("skip saving flow information, no configured flow found for bpmn: {}", bpmn);
                return;
            }
            String flowType = getTypeForFlow(config);
            logger.debug("processing key: {}", key);
            // One transaction per record, with nothing caught inside it: a record that fails part-way leaves nothing
            // behind. A failure inside used to be logged and the rest committed, so a transfer row could be saved
            // half-updated, or a failed save turned the commit into an UnexpectedRollbackException.
            inOneTransaction(() -> importRecord(record, bpmn, flowType, sample));
        } finally {
            ThreadLocalContextUtil.clear();
        }
    }

    /**
     * Runs the work in one transaction and, when it fails, throws the work's own failure. When the database goes away
     * part-way, the rollback fails too (its connection is closed). TransactionTemplate would then throw the rollback's
     * failure in place of the record's: a bare SQLException with no SQLState, which ImportFailures can't tell is
     * transient, so a MySQL restart dead-lettered the record instead of retrying it (PHEE-554, seen on Gazelle). Here
     * the rollback's failure is attached to the record's, as suppressed.
     */
    private void inOneTransaction(Runnable work) {
        PlatformTransactionManager transactions = transactionTemplate.getTransactionManager();
        TransactionStatus status = transactions.getTransaction(transactionTemplate);
        try {
            work.run();
        } catch (RuntimeException | Error failure) {
            try {
                transactions.rollback(status);
            } catch (RuntimeException rollbackFailure) {
                failure.addSuppressed(rollbackFailure);
            }
            throw failure;
        }
        transactions.commit(status);
    }

    private void importRecord(String record, String bpmn, String flowType, DocumentContext sample) {
        DocumentContext recordDocument = JsonPathReader.parse(record);
        logger.debug("from kafka: {}", recordDocument.jsonString());

        String valueType = recordDocument.read("$.valueType", String.class);
        logger.debug("processing {} event", valueType);

        Long workflowKey = recordDocument.read("$.value.processDefinitionKey");
        Long workflowInstanceKey = recordDocument.read("$.value.processInstanceKey");
        Long timestamp = recordDocument.read("$.timestamp");
        String bpmnElementType = recordDocument.read("$.value.bpmnElementType");
        String elementId = recordDocument.read("$.value.elementId");

        List<Object> entities;
        try {
            entities = switch (valueType) {
                case "DEPLOYMENT", "VARIABLE_DOCUMENT", "WORKFLOW_INSTANCE" -> List.of();
                case "PROCESS_INSTANCE" -> recordParser.processWorkflowInstance(recordDocument, bpmn, workflowInstanceKey, timestamp,
                        bpmnElementType, elementId, flowType, sample);
                case "JOB" -> recordParser.processTask(recordDocument, workflowInstanceKey, valueType, workflowKey, timestamp);
                case "VARIABLE" -> recordParser.processVariable(recordDocument, bpmn, workflowInstanceKey, workflowKey, timestamp, flowType,
                        sample);
                case "INCIDENT" -> recordParser.processIncident(timestamp, flowType, bpmn, sample, workflowInstanceKey);
                default -> throw new IllegalStateException("Unexpected event type: " + valueType);
            };
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Unreadable " + valueType + " record", e);
        }
        if (!entities.isEmpty()) {
            logger.debug("Saving {} entities", entities.size());
            entities.forEach(entity -> {
                if (entity instanceof Variable variable) {
                    variableRepository.save(variable);
                } else if (entity instanceof Task task) {
                    // a re-imported JOB record (a replaced thread, a replayed dead letter) added a second row (PHEE-554)
                    if (task.getRecordPosition() == null
                            || !taskRepository.existsByWorkflowInstanceKeyAndRecordPosition(task.getWorkflowInstanceKey(),
                                    task.getRecordPosition())) {
                        taskRepository.save(task);
                    }
                } else {
                    throw new IllegalStateException("Unexpected entity type: " + entity.getClass());
                }
            });
        }
    }

    private String getTypeForFlow(Optional<TransferTransformerConfig.Flow> config) {
        return config.map(TransferTransformerConfig.Flow::getType).orElse(null);
    }

    public Pair<String, String> retrieveTenant(DocumentContext record) {
        String bpmnProcessIdWithTenant = findBpmnProcessId(record);

        String[] split = bpmnProcessIdWithTenant.split("-");
        if (split.length < 2) {
            throw new RuntimeException("Invalid bpmnProcessId, has no tenant information: '" + bpmnProcessIdWithTenant + "'");
        }
        return Pair.of(split[0], split[1]);
    }

    private String findBpmnProcessId(DocumentContext record) {
        String bpmnProcessIdWithTenant = record.read("$.value.bpmnProcessId", String.class);
        if (bpmnProcessIdWithTenant == null) {
            logger.warn("can't find bpmnProcessId in record: {}, trying alternative ways..", record.jsonString());
            List<String> ids = record.read("$.value..bpmnProcessId", List.class);
            if (ids.size() > 1) {
                throw new RuntimeException("Invalid bpmnProcessIdWithTenant, has more than one bpmnProcessIds: '" + ids + "'");
            }
            bpmnProcessIdWithTenant = ids.get(0);
        }
        logger.debug("resolved bpmnProcessIdWithTenant: {}", bpmnProcessIdWithTenant);
        return bpmnProcessIdWithTenant;
    }
}
