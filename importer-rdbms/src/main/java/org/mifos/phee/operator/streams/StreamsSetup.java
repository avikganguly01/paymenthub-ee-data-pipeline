package org.mifos.phee.operator.streams;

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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.mifos.phee.operator.config.properties.ImporterKafkaProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.util.Pair;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.List;
import java.util.Optional;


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


    @PostConstruct
    public void setup() {
        logger.info("setting up kafka streams on topic `{}`", importerKafkaProperties.topic());
        // One record at a time, in the topic's order. The records were grouped into session windows by key, but the
        // exporter keys each record by its partition and position, so every window held one record: the grouping
        // only delayed each record by the window's gap and could hand them on out of order (#28). PHEE-525 handles
        // a record that arrives twice or late.
        streamsBuilder.stream(importerKafkaProperties.topic(), Consumed.with(STRING_SERDE, STRING_SERDE)).foreach(this::process);
    }

    public void process(String key, String record) {
        if (record == null) {
            logger.warn("skipping processing, null record for key: {}", key);
            return;
        }

        String bpmn;
        String tenantName;

        DocumentContext sample = JsonPathReader.parse(record);
        try {
            Pair<String, String> bpmnAndTenant = retrieveTenant(sample);
            bpmn = bpmnAndTenant.getFirst();
            tenantName = bpmnAndTenant.getSecond();
            logger.trace("resolving tenant server connection for tenant: {}", tenantName);
            DataSource tenant = tenantsService.getTenantDataSource(tenantName);
            ThreadLocalContextUtil.setTenant(tenant);
            ThreadLocalContextUtil.setTenantName(tenantName);
        } catch (Exception e) {
            logger.error("failed to process record: {}", record, e);
            return;
        }

        try {
            if (transferTransformerConfig.findFlow(bpmn).isEmpty()) {
                logger.warn("skip saving flow information, no configured flow found for bpmn: {}", bpmn);
                return;
            }
            Optional<TransferTransformerConfig.Flow> config = transferTransformerConfig.findFlow(bpmn);
            String flowType = getTypeForFlow(config);

            logger.debug("processing key: {}", key);

            transactionTemplate.executeWithoutResult(status -> {
                try {
                    DocumentContext recordDocument = JsonPathReader.parse(record);
                    logger.debug("from kafka: {}", recordDocument.jsonString());

                    String valueType = recordDocument.read("$.valueType", String.class);
                    logger.debug("processing {} event", valueType);

                    Long workflowKey = recordDocument.read("$.value.processDefinitionKey");
                    Long workflowInstanceKey = recordDocument.read("$.value.processInstanceKey");
                    Long timestamp = recordDocument.read("$.timestamp");
                    String bpmnElementType = recordDocument.read("$.value.bpmnElementType");
                    String elementId = recordDocument.read("$.value.elementId");
                    logger.debug("Processing document of type {}", valueType);

                    List<Object> entities = switch (valueType) {
                        case "DEPLOYMENT", "VARIABLE_DOCUMENT", "WORKFLOW_INSTANCE" -> List.of();
                        case "PROCESS_INSTANCE" -> {
                            yield recordParser.processWorkflowInstance(recordDocument, bpmn, workflowInstanceKey, timestamp, bpmnElementType, elementId, flowType, sample);
                        }

                        case "JOB" -> {
                            yield recordParser.processTask(recordDocument, workflowInstanceKey, valueType, workflowKey, timestamp);
                        }

                        case "VARIABLE" -> {
                            yield recordParser.processVariable(recordDocument, bpmn, workflowInstanceKey, workflowKey, timestamp, flowType, sample);
                        }

                        case "INCIDENT" -> {
                            yield recordParser.processIncident(timestamp, flowType, bpmn, sample, workflowInstanceKey);
                        }

                        default -> throw new IllegalStateException("Unexpected event type: " + valueType);
                    };
                    if (entities.size() != 0) {
                        logger.debug("Saving {} entities", entities.size());
                        entities.forEach(entity -> {
                            if (entity instanceof Variable) {
                                variableRepository.save((Variable) entity);
                            } else if (entity instanceof Task) {
                                taskRepository.save((Task) entity);
                            } else {
                                throw new IllegalStateException("Unexpected entity type: " + entity.getClass());
                            }
                        });
                    }
                } catch (Exception e) {
                    logger.error("failed to parse record: {}", record, e);
                }
            });
        } catch (Exception e) {
            logger.error("failed to process record for key: {}", key, e);

        } finally {
            ThreadLocalContextUtil.clear();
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
