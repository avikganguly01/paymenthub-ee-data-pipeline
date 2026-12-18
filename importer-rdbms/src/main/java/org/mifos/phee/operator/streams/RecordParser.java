package org.mifos.phee.operator.streams;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import org.mifos.phee.operator.config.TransferTransformerConfig;
import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.BatchRepository;
import org.mifos.phee.operator.entity.outboundmessages.OutboudMessages;
import org.mifos.phee.operator.entity.outboundmessages.OutboundMessagesRepository;
import org.mifos.phee.operator.entity.task.Task;
import org.mifos.phee.operator.entity.transactionrequest.TransactionRequest;
import org.mifos.phee.operator.entity.transactionrequest.TransactionRequestRepository;
import org.mifos.phee.operator.entity.transactionrequest.TransactionRequestState;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.mifos.phee.operator.entity.transfer.TransferStatus;
import org.mifos.phee.operator.entity.variable.Variable;
import org.mifos.phee.operator.entity.variable.VariableRepository;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.text.StringEscapeUtils;
import org.apache.logging.log4j.util.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.BeanWrapper;
import org.springframework.beans.PropertyAccessorFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import org.w3c.dom.Document;
import org.xml.sax.InputSource;

import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathFactory;
import java.io.IOException;
import java.io.StringReader;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Objects;
import java.util.HashMap;
import java.util.Map;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.mifos.phee.operator.util.OperatorUtils.strip;

@Component
public class RecordParser {

    @Autowired
    private InFlightTransferManager inFlightTransferManager;

    @Autowired
    private InflightTransactionRequestManager inflightTransactionRequestManager;

    @Autowired
    private InflightBatchManager inflightBatchManager;

    @Autowired
    private InflightOutboundMessageManager inflightOutboundMessageManager;

    @Autowired
    TransferRepository transferRepository;

    @Autowired
    TransactionRequestRepository transactionRequestRepository;

    @Autowired
    BatchRepository batchRepository;

    @Autowired
    VariableRepository variableRepository;

    @Autowired
    OutboundMessagesRepository outboundMessagesRepository;

    @Autowired
    TransferTransformerConfig transferTransformerConfig;

    private final DocumentBuilderFactory documentBuilderFactory = DocumentBuilderFactory.newInstance();

    private final XPathFactory xPathFactory = XPathFactory.newInstance();

    private final Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    private ObjectMapper objectMapper;

    @Transactional
    public List<Object> processWorkflowInstance(DocumentContext recordDocument, String bpmn, Long workflowInstanceKey, Long timestamp, String bpmnElementType, String elementId, String flowType, DocumentContext sample) {
        logger.debug("Processing workflow instance");
        String recordType = recordDocument.read("$.recordType", String.class);
        String intent = recordDocument.read("$.intent", String.class);
        Optional<TransferTransformerConfig.Flow> config = transferTransformerConfig.findFlow(bpmn);
        logger.debug("Inside processWorkflowInstance recordDocument {}", recordDocument);
        List<TransferTransformerConfig.Transformer> constantTransformers = transferTransformerConfig.getFlows().stream()
                .filter(it -> bpmn.equalsIgnoreCase(it.getName()))
                .flatMap(it -> it.getTransformers().stream())
                .filter(it -> Strings.isNotBlank(it.getConstant()))
                .toList();

        if ("TRANSFER".equalsIgnoreCase(flowType)) {
            logger.debug("Processing flow of type TRANSFER");
            Transfer transfer = inFlightTransferManager.retrieveOrCreateTransfer(bpmn, sample, "PROCESS_INSTANCE");
            if ("EVENT".equals(recordType) && "START_EVENT".equals(bpmnElementType) && "ELEMENT_ACTIVATED".equals(intent)) {
                transfer.setStartedAt(new Date(timestamp));
                transfer.setDirection(config.get().getDirection());
                logger.debug("found {} constant transformers for flow start {}", constantTransformers.size(), bpmn);
            } else if ("EVENT".equals(recordType) && "END_EVENT".equals(bpmnElementType) && "ELEMENT_COMPLETED".equals(intent)) {
                logger.info("finishing transfer for processInstanceKey: {} at elementId: {}", workflowInstanceKey, elementId);
                transfer.setCompletedAt(new Date(timestamp));
                transfer.setStatus(transferStatusFor(bpmnElementType, intent, elementId));
            } else if (transferStatusFor(bpmnElementType, intent, elementId) instanceof TransferStatus waiting) {
                // the flow waits for an operator: UNKNOWN or EXCEPTION until the decision reaches an end event (PHEE-477)
                logger.warn("transfer for processInstanceKey: {} is {} at elementId: {}, operator decision needed",
                        workflowInstanceKey, waiting, elementId);
                transfer.setStatus(waiting);
            }
            constantTransformers.forEach(it -> applyTransformer(transfer, null, null, it));
            transferRepository.save(transfer);
        } else if ("TRANSACTION-REQUEST".equalsIgnoreCase(flowType)) {
            logger.debug("Processing flow of type TRANSACTION");
            TransactionRequest transactionRequest = inflightTransactionRequestManager.retrieveOrCreateTransaction(bpmn, sample);
            if ("ELEMENT_ACTIVATING".equals(intent)) {
                transactionRequest.setStartedAt(new Date(timestamp));
                transactionRequest.setDirection(config.get().getDirection());
                logger.debug("found {} constant transformers for flow start {}", constantTransformers.size(), bpmn);
            } else if ("ELEMENT_COMPLETED".equals(intent)) {
                logger.info("finishing transaction for processInstanceKey: {} at elementId: {}", workflowInstanceKey, elementId);
                transactionRequest.setCompletedAt(new Date(timestamp));
                if(!config.get().getName().contains("bill_request")) {
                    if (StringUtils.isNotEmpty(elementId) && elementId.contains("Failed")) {
                        transactionRequest.setState(TransactionRequestState.FAILED);
                    } else {
                        transactionRequest.setState(TransactionRequestState.ACCEPTED);
                    }
                }
            }
            constantTransformers.forEach(it -> applyTransformer(transactionRequest, null, null, it));
            transactionRequestRepository.save(transactionRequest);
        } else if ("BATCH".equalsIgnoreCase(flowType)) {
            logger.debug("Processing flow of type BATCH");
            Batch batch = inflightBatchManager.retrieveOrCreateBatch(bpmn, sample);
            if (isProcessStart(bpmnElementType, intent)) {
                batch.setStartedAt(new Date(timestamp));
                logger.debug("found {} constant transformers for flow start {}", constantTransformers.size(), bpmn);
            } else if ("ELEMENT_COMPLETED".equals(intent)) {
                inflightBatchManager.checkWorkerIdAndUpdateTransferData(batch, workflowInstanceKey, timestamp,
                        isProcessEnd(bpmnElementType, intent));
                if (isProcessEnd(bpmnElementType, intent)) {
                    batch.setCompletedAt(new Date(timestamp));
                }
                if (isFailedEnd(bpmnElementType, intent, elementId)) {
                    logger.warn("Batch {} ended at failure event {}", batch.getBatchId(), elementId);
                    batch.setNote(failedNote(elementId, storedValue(workflowInstanceKey, "errorCode"),
                            storedValue(workflowInstanceKey, "errorDescription")));
                    // no outcome will come for a CLOSEDLOOP row still unreported: it would stay ongoing (PHEE-486)
                    inflightBatchManager.closeUnreportedClosedLoopRows(workflowInstanceKey, timestamp,
                            failedNote(elementId, storedValue(workflowInstanceKey, "errorCode"),
                                    storedValue(workflowInstanceKey, "errorDescription")));
                }
            }
            constantTransformers.forEach(it -> applyTransformer(batch, null, null, it));
            batchRepository.save(batch);
        } else if ("OUTBOUND_MESSAGES".equalsIgnoreCase(flowType)) {
            logger.debug("Processing flow of type OUTBOUND MESSAGES");
            OutboudMessages outboudMessages = inflightOutboundMessageManager.retrieveOrCreateOutboundMessage(bpmn, recordDocument);
            if ("ELEMENT_ACTIVATING".equals(intent)) {
                outboudMessages.setSubmittedOnDate(new Date(timestamp));
            } else if ("ELEMENT_COMPLETED".equals(intent)) {
                outboudMessages.setDeliveredOnDate(new Date(timestamp));
            }
            outboundMessagesRepository.save(outboudMessages);
            constantTransformers.forEach(it -> applyTransformer(outboudMessages, null, null, it));
        } else {
            logger.error("No matching flow types for the given request");
        }
        return List.of();
    }

    /** Batch note for a batch whose flow failed; same text the incident path writes. */
    static final String FAILED_BATCH_NOTE = "Failed Batch Request";

    /** The batches table's NOTE column is varchar(255). */
    static final int NOTE_LENGTH = 255;

    /**
     * "Failed Batch Request: <end event>", then why, when the flow says: bulk-processor sets errorCode (e.g.
     * BATCH_ACCOUNT_LOOKUP_FAILED) and errorDescription. The bff recognises a failed batch by the prefix, so the
     * reason can follow it (PHEE-512: a failed batch carried no reason).
     */
    static String failedNote(String elementId, String errorCode, String errorDescription) {
        StringBuilder note = new StringBuilder(FAILED_BATCH_NOTE).append(": ").append(elementId);
        if (errorCode != null && !errorCode.isBlank()) {
            note.append(" (").append(errorCode);
            if (errorDescription != null && !errorDescription.isBlank()) {
                note.append(": ").append(errorDescription);
            }
            note.append(')');
        }
        return note.length() <= NOTE_LENGTH ? note.toString() : note.substring(0, NOTE_LENGTH - 1) + "…";
    }

    /** A workflow variable's stored value, unquoted, or null. */
    String storedValue(Long workflowInstanceKey, String name) {
        return variableRepository.findFirstByWorkflowInstanceKeyAndNameOrderByTimestampDesc(workflowInstanceKey, name).map(Variable::getValue)
                .filter(v -> !"null".equals(v)).orElse(null);
    }

    /** Element ids containing this mark the point where a transfer's outcome is unknown (PHEE-477). */
    static final String STATUS_UNKNOWN_MARKER = "StatusUnknown";

    /**
     * Element ids containing this mark a point where the transfer's outcome is known but Payment Hub's own booking failed
     * (the account system couldn't book or release the payer's funds), and an operator has to decide (PHEE-477).
     */
    static final String STATUS_EXCEPTION_MARKER = "StatusException";

    /**
     * The transfer status a process-instance event of a transfer flow implies, or null if it implies none.
     * <ul>
     * <li>an end event completing: FAILED if its id contains "Failed", else COMPLETED</li>
     * <li>an element whose id contains "StatusUnknown" activating: UNKNOWN. Payment Hub doesn't know whether the
     * switch committed the transfer, the payer's hold is still in place, and an operator has to decide.</li>
     * <li>an element whose id contains "StatusException" activating: EXCEPTION. The outcome is known, but booking or
     * releasing the payer's funds failed, and an operator has to decide.</li>
     * </ul>
     */
    static TransferStatus transferStatusFor(String bpmnElementType, String intent, String elementId) {
        if ("END_EVENT".equals(bpmnElementType) && "ELEMENT_COMPLETED".equals(intent)) {
            return isFailedEnd(bpmnElementType, intent, elementId) ? TransferStatus.FAILED : TransferStatus.COMPLETED;
        }
        if (!"ELEMENT_ACTIVATED".equals(intent) || StringUtils.isEmpty(elementId)) {
            return null;
        }
        if (elementId.contains(STATUS_UNKNOWN_MARKER)) {
            return TransferStatus.UNKNOWN;
        }
        if (elementId.contains(STATUS_EXCEPTION_MARKER)) {
            return TransferStatus.EXCEPTION;
        }
        return null;
    }

    /** True for a completing end event whose id contains "Failed", the convention transfers already use. */
    static boolean isFailedEnd(String bpmnElementType, String intent, String elementId) {
        return "END_EVENT".equals(bpmnElementType) && "ELEMENT_COMPLETED".equals(intent)
                && StringUtils.isNotEmpty(elementId) && elementId.contains("Failed");
    }

    /**
     * True when the batch flow's process instance itself starts. Every element of the flow also
     * emits ELEMENT_ACTIVATING, so the batch start time is taken only from the PROCESS element.
     */
    static boolean isProcessStart(String bpmnElementType, String intent) {
        return "PROCESS".equals(bpmnElementType) && "ELEMENT_ACTIVATING".equals(intent);
    }

    /** True when the batch flow's process instance completes, not when one of its elements does. */
    static boolean isProcessEnd(String bpmnElementType, String intent) {
        return "PROCESS".equals(bpmnElementType) && "ELEMENT_COMPLETED".equals(intent);
    }

    public void updateRtpTransaction(TransactionRequest transactionRequest, String value){
        if(value.equals("INITIATED")){
            transactionRequest.setState(TransactionRequestState.INITIATED);
        } else if(value.equals("IN_PROGRESS")){
            transactionRequest.setState(TransactionRequestState.IN_PROGRESS);
        } else if(value.equals("REQUEST_ACCEPTED")){
            transactionRequest.setState(TransactionRequestState.REQUEST_ACCEPTED);
        } else if (value.equals("ACCEPTED")){
            transactionRequest.setState(TransactionRequestState.ACCEPTED);
        } else if(value.equals("SUCCESS")){
            transactionRequest.setState(TransactionRequestState.SUCCESS);
        }
    }

    public List<Object> processVariable(DocumentContext recordDocument, String bpmn, Long workflowInstanceKey, Long workflowKey, Long timestamp, String flowType, DocumentContext sample)throws JsonProcessingException {
        logger.debug("Processing variable instance");
        String variableName = recordDocument.read("$.value.name", String.class);
        String variableValue = recordDocument.read("$.value.value", String.class);
        String value = variableValue.startsWith("\"") && variableValue.endsWith("\"") ? StringEscapeUtils.unescapeJson(variableValue.substring(1, variableValue.length() - 1)) : variableValue;

        Long position = recordPosition(recordDocument);
        if (isOlderThanStored(workflowInstanceKey, variableName, timestamp, position)) {
            // a duplicate or out-of-order record (a broker restart re-exports from the last acknowledged position):
            // storing it, or copying it onto the transfer, would overwrite a newer value (PHEE-525). The order
            // is the broker's clock, so a clock that went back would also land here: WARN, so it can be seen.
            logger.warn("Skipping variable {} of instance {}: its record ({}) is older than the stored value", variableName,
                    workflowInstanceKey, timestamp);
            return List.of();
        }

        List<Object> results = List.of(
                new Variable()
                        .withWorkflowInstanceKey(workflowInstanceKey)
                        .withName(variableName)
                        .withWorkflowKey(workflowKey)
                        .withTimestamp(timestamp)
                        .withPosition(position)
                        .withValue(value));

        if(variableName.equals("subBatchDetails")) {
            parseSubBatchDetails(variableValue);
        }

        if (variableName.equals("rejectedPayees")) {
            // the payees the batch account lookup left out, counted in the batch's figures as failed (PHEE-542)
            inflightBatchManager.recordRejectedPayees(workflowInstanceKey, value, timestamp);
        }

        if (variableName.equals(InflightBatchManager.STATUS_MAP) || variableName.equals(InflightBatchManager.ERROR_MAP)
                || variableName.equals(InflightBatchManager.PARTIES_MAP)) {
            // the paying bank's outcome of each row of a handed-off CLOSEDLOOP batch (PHEE-486)
            inflightBatchManager.recordClosedLoopOutcomes(workflowInstanceKey, variableName, value, timestamp);
        }

        if (variableName.equals(InflightBatchManager.OUTCOMES_FILE)) {
            // the same outcomes, in a file in the bucket: as variables, a large hand-off's didn't fit (PHEE-486)
            inflightBatchManager.recordClosedLoopOutcomesFile(workflowInstanceKey, value, timestamp);
        }

        if (variableName.equals("failedTransactionFile")) {
            // insert the transaction into transfer table
            logger.debug("Name {} and value: {}", variableName, value);
            inflightBatchManager.updateTransferTableWithFailedTransaction(workflowInstanceKey, value);
        }

        if (variableName.equals("batchId")) {
            logger.info("store batchid {} in tempDocStore for instance {}", strip(value), workflowInstanceKey);
            inflightBatchManager.storeBatchId(workflowInstanceKey, value);
            // a rejectedPayees value that came before the batch ID (PHEE-490)
            inflightBatchManager.recordStoredRejectedPayees(workflowInstanceKey);
        }

        logger.debug("finding transformers for bpmn: {} and variable: {}", bpmn, variableName);
        List<TransferTransformerConfig.Transformer> matchingTransformers = transferTransformerConfig.getFlows().stream()
                .filter(it -> bpmn.equalsIgnoreCase(it.getName()))
                .flatMap(it -> it.getTransformers().stream())
                .filter(it -> variableName.equalsIgnoreCase(it.getVariableName()))
                .toList();

        matchTransformerForFlowType(flowType, bpmn, sample, matchingTransformers, variableName, value, fieldValue(variableValue, value), workflowInstanceKey);

        return results;
    }

    /** Whether a newer record of this variable is already stored. Records at the same millisecond aren't older. */
    boolean isOlderThanStored(Long workflowInstanceKey, String variableName, Long timestamp) {
        return isOlderThanStored(workflowInstanceKey, variableName, timestamp, null);
    }

    /**
     * Whether a newer record of this variable is already stored. By record position when both have one: a workflow's
     * records keep their partition's order, which the broker's wall clock may not (PHEE-528). Otherwise by
     * timestamp, as rows stored before the position column have none. The same position or millisecond isn't older.
     */
    boolean isOlderThanStored(Long workflowInstanceKey, String variableName, Long timestamp, Long position) {
        return variableRepository.findFirstByWorkflowInstanceKeyAndNameOrderByTimestampDesc(workflowInstanceKey, variableName)
                .map(stored -> {
                    if (position != null && stored.getPosition() != null) {
                        return stored.getPosition() > position;
                    }
                    return timestamp != null && stored.getTimestamp() != null && stored.getTimestamp() > timestamp;
                }).orElse(false);
    }

    /** The record's position, or null when the record has none (it always has, from the exporter). */
    static Long recordPosition(DocumentContext record) {
        try {
            Number position = record.read("$.position");
            return position == null ? null : position.longValue();
        } catch (com.jayway.jsonpath.PathNotFoundException e) {
            return null;
        }
    }

    @Transactional
    private void matchTransformerForFlowType(String flowType, String bpmn, DocumentContext sample, List<TransferTransformerConfig.Transformer> matchingTransformers, String variableName, String value, String fieldValue, Long workflowInstanceKey) {
        Optional<TransferTransformerConfig.Flow> config = transferTransformerConfig.findFlow(bpmn);
        if ("TRANSFER".equalsIgnoreCase(flowType)) {
            Transfer transfer = inFlightTransferManager.retrieveOrCreateTransfer(bpmn, sample, "VARIABLE");
            matchingTransformers.forEach(transformer -> applyTransformer(transfer, variableName, fieldValue, transformer));
            transferRepository.save(transfer);
        } else if ("TRANSACTION-REQUEST".equalsIgnoreCase(flowType)) {
            TransactionRequest transactionRequest = inflightTransactionRequestManager.retrieveOrCreateTransaction(bpmn, sample);
            if(variableName.equals("state")){
                updateRtpTransaction(transactionRequest, value);
            }
            matchingTransformers.forEach(transformer -> applyTransformer(transactionRequest, variableName, fieldValue, transformer));
            transactionRequestRepository.save(transactionRequest);
        } else if ("BATCH".equalsIgnoreCase(flowType)) {
            Batch batch = inflightBatchManager.retrieveOrCreateBatch(bpmn, sample);
            // Duplicate parent check BEFORE applying transformer to avoid JPA auto-flush writing
            // the in-memory batchId to DB before the duplicate lookup query runs (which would
            // cause NonUniqueResultException since both rows would then match the WHERE clause).
            if (variableName.equals("batchId") && batch.getSubBatchId() == null && batch.getBatchId() == null) {
                List<Batch> existingParents = batchRepository.findAllByBatchIdAndSubBatchIdIsNull(value);
                if (!existingParents.isEmpty() && !existingParents.get(0).getId().equals(batch.getId())) {
                    logger.info("Duplicate parent batch row detected for batchId={}, deleting orphan row id={}, using parent id={}",
                            value, batch.getId(), existingParents.get(0).getId());
                    batchRepository.delete(batch);
                    // storeBatchId so future lookups for this workflowInstanceKey find the existing parent
                    inflightBatchManager.storeBatchId(workflowInstanceKey, value);
                    return;
                }
            }
            matchingTransformers.forEach(transformer -> applyTransformer(batch, variableName, fieldValue, transformer));
            batchRepository.save(batch);
            if (variableName.equals("filename")) {
                logger.info("store filename {} in tempDocStore for instance {}", strip(value), workflowInstanceKey);
                inflightBatchManager.storeBatchFileName(workflowInstanceKey, value);
            }
            if (variableName.equals("batchId")) {
                logger.info("store batchid {} in tempDocStore for instance {}", strip(value), workflowInstanceKey);
                inflightBatchManager.storeBatchId(workflowInstanceKey, value);
            }
        } else if ("OUTBOUND_MESSAGES".equalsIgnoreCase(flowType)) {
            OutboudMessages outboudMessages = inflightOutboundMessageManager.retrieveOrCreateOutboundMessage(bpmn, sample);
            matchingTransformers.forEach(transformer -> applyTransformer(outboudMessages, variableName, fieldValue, transformer));
            outboundMessagesRepository.save(outboudMessages);
        } else {
            logger.error("No matching flow types for the given request");
        }
    }

    public List<Object> processTask(DocumentContext recordDocument, Long workflowInstanceKey, String valueType, Long workflowKey, Long timestamp) {
        logger.debug("Processing task instance");
        return List.of(
                new Task()
                        .withWorkflowInstanceKey(workflowInstanceKey)
                        .withWorkflowKey(workflowKey)
                        .withTimestamp(timestamp)
                        .withIntent(recordDocument.read("$.intent", String.class))
                        .withRecordType(valueType)
                        .withType(recordDocument.read("$.value.type", String.class))
                        .withElementId(recordDocument.read("$.value.elementId", String.class))
                        .withRecordPosition(recordPosition(recordDocument))
        );
    }

    @Transactional
    public List<Object> processIncident(Long timestamp, String flowType, String bpmn, DocumentContext sample, Long workflowInstanceKey) {
        logger.debug("Processing incident instance");
        if ("TRANSFER".equalsIgnoreCase(flowType)) {
            Transfer transfer = inFlightTransferManager.retrieveOrCreateTransfer(bpmn, sample, "INCIDENT");
            //Skipping dummy transfer cases
            if(transfer.getWorkflowInstanceKey().equals(0L) || transfer.getErrorInformation().equals("404")) {
            } else {
                logger.info("failing Transfer {} based on incident event", transfer.getTransactionId());
                transfer.setStatus(TransferStatus.EXCEPTION);
                transfer.setCompletedAt(new Date(timestamp));
                transferRepository.save(transfer);
            }
        } else if ("TRANSACTION-REQUEST".equalsIgnoreCase(flowType)) {
            TransactionRequest transactionRequest = inflightTransactionRequestManager.retrieveOrCreateTransaction(bpmn, sample);
            logger.warn("failing Transaction {} based on incident event", transactionRequest.getTransactionId());
            transactionRequest.setState(TransactionRequestState.FAILED);
            transactionRequest.setCompletedAt(new Date(timestamp));
            transactionRequestRepository.save(transactionRequest);
        } else if ("BATCH".equalsIgnoreCase(flowType)) {
            Batch batch = inflightBatchManager.retrieveOrCreateBatch(bpmn, sample);
            logger.warn("failing Batch {} based on incident event", batch.getBatchId());
            batch.setNote("Failed Batch Request");
            batch.setCompletedAt(new Date(timestamp));
            batchRepository.save(batch);
        } else if ("OUTBOUND_MESSAGES".equalsIgnoreCase(flowType)) {
            OutboudMessages outboudMessages = inflightOutboundMessageManager.retrieveOrCreateOutboundMessage(bpmn, sample);
            logger.warn("failing Outbound Message Request {} based on incident event", outboudMessages.getInternalId());
            outboudMessages.setDeliveredOnDate(new Date(timestamp));
            outboudMessages.setDeliveryErrorMessage("Failed Message Request");
            outboundMessagesRepository.save(outboudMessages);
        } else {
            logger.error("No flow type for the incident event");
        }
        return List.of();
    }

    /**
     * The value a transformer stores for a variable. Zeebe exports a variable set to null as the JSON literal
     * {@code null}; stored as it is, that is the four-character string "null" (a GovStack-less batch's
     * registeringInstitutionId, for example), not SQL NULL. A JSON string "null" arrives quoted and is kept.
     */
    static String fieldValue(String rawVariableValue, String value) {
        return "null".equals(rawVariableValue) ? null : value;
    }

    void applyTransformer(Object object, String variableName, String variableValue, TransferTransformerConfig.Transformer transformer) {
        logger.debug("applying transformer for field: {}", transformer.getField());
        try {
            String fieldName = transformer.getField();
            if (Strings.isNotBlank(transformer.getConstant())) {
                logger.debug("setting constant value: {}", transformer.getConstant());
                PropertyAccessorFactory.forBeanPropertyAccess(object).setPropertyValue(fieldName, transformer.getConstant());
                return;
            }

            if (variableValue == null) {
                // a null variable: a plain field is cleared; a JSON path or XPath has nothing to read
                if (Strings.isBlank(transformer.getJsonPath()) && Strings.isBlank(transformer.getXpath())) {
                    logger.debug("setting field {} to null from null variable {}", fieldName, variableName);
                    setField(object, fieldName, null);
                }
                return;
            }

            if (Strings.isNotBlank(transformer.getJsonPath())) {
                try {
                    JsonNode jsonNode = objectMapper.readTree(variableValue);
                    if (jsonNode.isArray()) {
                        // It's a JSON array
                        for (JsonNode jsonObject : jsonNode) {
                            processJsonObject(jsonObject,transformer,object,fieldName,variableName,variableValue);
                        }
                    } else if (jsonNode.isObject()) {
                        // It's a JSON object
                        processJsonObject(jsonNode,transformer,object,fieldName,variableName,variableValue);
                    } else {
                        logger.warn("not a JSON object or array, skipping transformer for field {}: {}", fieldName, variableValue);
                    }
                } catch (IOException e) {
                    logger.error("failed to read variable {} as JSON while setting field {}", variableName, fieldName, e);
                }
                return;
            }

            if (Strings.isNotBlank(transformer.getXpath())) {
                logger.debug("applying xpath for variable {}", variableName);
                Document document = documentBuilderFactory.newDocumentBuilder().parse(new InputSource(new StringReader(variableValue)));
                String result = xPathFactory.newXPath().compile(transformer.getXpath()).evaluate(document);
                logger.debug("xpath result: {} for variable {}", result, variableName);
                if (StringUtils.isNotBlank(result)) {
                    setField(object, fieldName, result);
                } else {
                    logger.error("null result when setting field {} from variable {}. Xpath: {}, variable value: {}", fieldName, variableName, transformer.getXpath(), variableValue);
                }
                return;
            }

            logger.debug("setting simple variable value: {} for variable {}", variableValue, variableName);
            setField(object, fieldName, variableValue);

        } catch (Exception e) {
            logger.error("failed to apply transformer {} to variable {}", transformer, variableName, e);
        }
    }

    /**
     * Sets a field from a Zeebe variable value. Zeebe serialises numbers as decimals ("26.0"), which Spring cannot
     * convert to a Long or Integer field such as the batch amounts; a decimal that is exactly a whole number is
     * converted to one. A real fraction is still rejected (with the field named) rather than rounded.
     */
    static void setField(Object object, String fieldName, String value) {
        BeanWrapper wrapper = PropertyAccessorFactory.forBeanPropertyAccess(object);
        Class<?> type = wrapper.getPropertyType(fieldName);
        boolean wholeNumberField = type == Long.class || type == long.class || type == Integer.class || type == int.class;
        if (wholeNumberField && value != null && value.contains(".")) {
            try {
                value = new BigDecimal(value.trim()).toBigIntegerExact().toString();
            } catch (NumberFormatException | ArithmeticException e) {
                throw new IllegalArgumentException("field " + fieldName + " holds a whole number, cannot store " + value, e);
            }
        }
        wrapper.setPropertyValue(fieldName, value);
    }

    private void processJsonObject(JsonNode jsonNode, TransferTransformerConfig.Transformer transformer, Object object, String fieldName, String variableName, String variableValue) {
        DocumentContext document = JsonPath.parse(jsonNode.toString());
        Object result = document.read(transformer.getJsonPath());
        logger.debug("Results:{}",result);

        String value = null;
        if (result != null) {
            if (result instanceof String) {
                value = (String) result;
            }
            if (result instanceof List) {
                value = ((List<?>) result).stream().map(Object::toString).collect(Collectors.joining(" "));
            } else {
                value = result.toString();
            }
            setField(object, fieldName, value);
        }

        if (StringUtils.isBlank(value)) {
            logger.error("null result when setting field {} from variable {}. Jsonpath: {}, variable value: {}", fieldName, variableName, transformer.getJsonPath(), variableValue);
        }
    }

    @Transactional
    public void parseSubBatchDetails(String jsonString) throws JsonProcessingException {
        List<Batch> batches = Arrays.asList(objectMapper.readValue(jsonString, Batch[].class));
        logger.debug("Inside parseSubBatchDetails batch size - {}", batches.size());
        // a sub-batch has its parent's currency (PHEE-529); if the parent has none yet, it passes it on when it
        // gets one. Looked up once per batch ID, and with findAll: duplicate parent rows have happened (see above)
        Map<String, String> parentCurrency = new HashMap<>();
        for (Batch bt : batches) {
            if (batchRepository.findBySubBatchId(bt.getSubBatchId()).isPresent()) {
                continue; // an existing row isn't saved again
            }
            if (bt.getCurrency() == null && bt.getBatchId() != null) {
                bt.setCurrency(parentCurrency.computeIfAbsent(bt.getBatchId(), id -> batchRepository.findAllByBatchIdAndSubBatchIdIsNull(id)
                        .stream().map(Batch::getCurrency).filter(Objects::nonNull).findFirst().orElse(null)));
            }
            batchRepository.save(bt);
        }
    }
}
