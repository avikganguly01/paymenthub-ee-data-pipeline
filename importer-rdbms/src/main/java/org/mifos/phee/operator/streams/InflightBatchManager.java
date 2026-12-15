package org.mifos.phee.operator.streams;

import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import java.util.ArrayList;

import com.fasterxml.jackson.databind.ObjectMapper;

import com.fasterxml.jackson.databind.JsonNode;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import com.jayway.jsonpath.DocumentContext;
import org.mifos.phee.operator.config.TransferTransformerConfig;
import org.mifos.phee.operator.entity.batch.Batch;
import org.mifos.phee.operator.entity.batch.BatchRepository;
import org.mifos.phee.operator.entity.batch.Transaction;
import org.mifos.phee.operator.entity.tenant.ThreadLocalContextUtil;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.mifos.phee.operator.entity.transfer.TransferStatus;
import org.mifos.phee.operator.entity.variable.Variable;
import org.mifos.phee.operator.entity.variable.VariableRepository;
import org.mifos.phee.operator.file.CsvFileService;
import org.mifos.phee.operator.file.FileTransferService;
import org.mifos.phee.operator.util.BatchFormatToTransferMapper;
import org.mifos.phee.operator.util.PaymentModeEnum;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.mifos.phee.operator.config.properties.ApplicationProperties;
import org.mifos.phee.operator.config.properties.InflightBatchProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.Date;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executor;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.mifos.phee.operator.util.OperatorUtils.strip;

@Component
public class InflightBatchManager {

    @Autowired
    BatchRepository batchRepository;

    @Autowired
    TransferRepository transferRepository;
    @Autowired
    TransferTransformerConfig transferTransformerConfig;

    @Autowired
    private FileTransferService fileTransferService;

    @Autowired
    private CsvFileService csvFileService;

    @Autowired
    private ApplicationProperties applicationProperties;

    /** Where the file name and batch ID come from when the in-memory entry is gone (PHEE-527). */
    @Autowired
    VariableRepository variableRepository;

    /**
     * What the importer keeps about a batch workflow while it runs: its file name, batch ID, and whether its
     * transfers have been listed from the file. One entry per workflow, so every record of the workflow that reads it
     * keeps all three alive (PHEE-520 review: separate entries expired separately).
     */
    record InflightBatch(String fileName, String batchId, boolean transfersListed) {
        InflightBatch withFileName(String f) { return new InflightBatch(f, batchId, transfersListed); }
        InflightBatch withBatchId(String b) { return new InflightBatch(fileName, b, transfersListed); }
        InflightBatch listed() { return new InflightBatch(fileName, batchId, true); }
    }

    // Bounded, so the importer doesn't keep an entry for every batch it has seen since it started.
    // Entries aren't removed when a workflow completes: other records of the same workflow can still
    // be processed after the completion record.
    private final Cache<Long, InflightBatch> inflightBatches;

    /** Why a transfer still open at the batch's end is closed as failed. */
    static final String NOT_IN_FINAL_FILE = "Not in the batch file when the batch completed (removed by account lookup or de-duplication)";

    private final Logger logger = LoggerFactory.getLogger(this.getClass());

    @Autowired
    public InflightBatchManager(InflightBatchProperties properties) {
        this(properties, Ticker.systemTicker(), Runnable::run);
    }

    InflightBatchManager(InflightBatchProperties properties, Ticker ticker, Executor executor) {
        this.inflightBatches = newCache(properties, ticker, executor);
    }

    private static <V> Cache<Long, V> newCache(InflightBatchProperties properties, Ticker ticker, Executor executor) {
        return Caffeine.newBuilder().expireAfterAccess(properties.expireAfterAccess()).maximumSize(properties.maximumSize())
                .ticker(ticker).executor(executor).build();
    }

    public Batch retrieveOrCreateBatch(String bpmn, DocumentContext record) {
        Long processInstanceKey = record.read("$.value.processInstanceKey", Long.class);
        Optional<TransferTransformerConfig.Flow> config = transferTransformerConfig.findFlow(bpmn);

        Optional<Batch> batchOptional = batchRepository.findByWorkflowInstanceKey(processInstanceKey);
        if (batchOptional.isEmpty()) {
            logger.debug("Creating new Batch for processInstanceKey: {}", processInstanceKey);
            String batchId = getBatchId(processInstanceKey);

            if (batchId != null && batchRepository.findByBatchIdAndSubBatchIdIsNull(batchId).isEmpty()) {
                Batch batch = new Batch(processInstanceKey);
                batchRepository.save(batch);
                return batch;
            }
            else if (batchId != null) {
                Batch batch = batchRepository.findByBatchIdAndSubBatchIdIsNull(batchId).orElse(null);
                assert batch != null;
                return batch;
            }
            else{
                Batch batch = new Batch(processInstanceKey);
                batchRepository.save(batch);
                return batch;
            }
        } else {
            logger.debug("Found existing Batch for processInstanceKey: {}", processInstanceKey);
        }

        return batchOptional.orElse(null);
    }


    /**
     * Lists the batch's transfers from its file: once, when the file name is first known, and again when the process
     * completes ({@code processEnd}), when the transfers get their final state and completion time. It used to be
     * downloaded and every transfer re-saved on every element completion: about 40 times per batch on Gazelle
     * (PHEE-520).
     *
     * <p>The "listed" mark is set before the record's transaction commits; if that transaction rolls back, the
     * transfers appear at the process's completion instead.
     */
    public void checkWorkerIdAndUpdateTransferData(Batch batch, Long workflowInstanceKey, Long timestamp, boolean processEnd) {
        InflightBatch inflight = inflightBatches.getIfPresent(workflowInstanceKey); // also keeps the entry alive
        if (!processEnd && inflight != null && inflight.transfersListed()) {
            return; // listed already; the process's completion updates them
        }
        if (updateTransferTableForBatch(batch, workflowInstanceKey, processEnd ? timestamp : null, storedOutcomes(workflowInstanceKey))) {
            inflightBatches.asMap().computeIfPresent(workflowInstanceKey, (key, entry) -> entry.listed());
        }
    }

    /** @return whether the batch file was read; false when its name isn't known yet or it couldn't be downloaded */
    private boolean updateTransferTableForBatch(Batch batch, Long workflowInstanceKey, Long completeTimestamp, ClosedLoopOutcomes outcomes) {
        String filename = getBatchFileName(workflowInstanceKey);
        logger.debug("Filename {}", filename);
        if (filename == null) {
            return false;
        }
        String regex = ".*_sub-batch-([\\w-]+)\\.csv"; //payee DFSP Id for sub batch are extracted from the sub batch file name when party lookup is enabled and it is successful
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(filename);


        filename = strip(filename);
        String localFilePath = fileTransferService.downloadFile(filename, applicationProperties.bucketName());
        if (localFilePath == null) {
            logger.error("Null localFilePath, Error updating transfer table for batch with instance key {} and batch filename {}",
                    workflowInstanceKey, filename);
            return false;
        }
        List<Transaction> transactionList = csvFileService.getTransactionList(filename);
        if (transactionList == null) {
            return false; // unreadable (logged by the CSV service): tried again at the next element
        }
        setCurrency(batch, getBatchId(workflowInstanceKey), transactionList);
        // a batch handed off to this bank by a programme's bank: channel pays its CLOSEDLOOP rows, and its transfer
        // flows record them; listed here as well, each row was counted twice and the batch never finished (PHEE-486)
        boolean handedOff = storedVariable(workflowInstanceKey, PROGRAM_BATCH_ID) != null;
        java.util.Set<String> inFile = new java.util.HashSet<>();
        for (Transaction transaction : transactionList) {
            inFile.add(transaction.getRequestId());
            Transfer transfer = BatchFormatToTransferMapper.mapToTransferEntity(transaction);
            transfer.setWorkflowInstanceKey(workflowInstanceKey);
            // completed only when the process is: an element's completion isn't the transfer's
            transfer.setCompletedAt(completeTimestamp == null ? null : new Date(completeTimestamp));
            transfer.setTransactionId(transaction.getRequestId());
            transfer.setClientCorrelationId(UUID.randomUUID().toString());
            if (matcher.matches() && isDfspSuffix(matcher.group(1))) {
                String payeeDfspId = matcher.group(1);
                transfer.setPayeeDfspId(payeeDfspId);
            }

            transfer.setPayerDfspId(ThreadLocalContextUtil.getTenantName());
            String batchId = getBatchId(workflowInstanceKey);
            if(transaction.getBatchId() == null || transaction.getBatchId().isEmpty())
            {
                transfer.setBatchId(batchId);
            }else {
                transfer.setBatchId(transaction.getBatchId());
            }
            transfer.setPayeeFeeCurrency(transaction.getCurrency());
            transfer.setPayeeFee(BigDecimal.ZERO);
            transfer.setPayerFeeCurrency(transaction.getCurrency());
            transfer.setPayerFee(BigDecimal.ZERO);
            if (isClosedLoop(transaction.getPaymentMode()) && !handedOff) {
                // the paying bank's outcome of the row, when it has reported one; the status was made up from the
                // batch's counters, and the mode check was case-sensitive, so no row was recorded (PHEE-486)
                // until the paying bank reports who it debited and credited, the file's payee stands only for a row
                // not stored yet: it mustn't replace what the paying bank reported
                Transfer fromFile = outcomes.hasParties(transaction.getRequestId()) ? null : withoutPayee(transfer);
                outcomes.applyTo(transfer, transaction.getRequestId());
                if (batch != null && batch.getStartedAt() != null) {
                    transfer.setStartedAt(batch.getStartedAt());
                }
                transfer = updatedExistingRecord(transfer, batchId);
                if (fromFile != null && transfer.getPayeePartyId() == null) {
                    transfer.setPayeePartyId(fromFile.getPayeePartyId());
                    transfer.setPayeePartyIdType(fromFile.getPayeePartyIdType());
                }
                if (transfer.getStatus() == null) {
                    transfer.setStatus(TransferStatus.IN_PROGRESS); // listed, not yet paid
                }
                transferRepository.save(transfer);
            }
            logger.debug("Saved transfer with batchId: {}", transfer.getBatchId());
        }
        if (completeTimestamp != null) {
            closeTransfersNotInFile(workflowInstanceKey, inFile, new Date(completeTimestamp));
        }
        return true;
    }

    /**
     * Sets the batch's currency from its file's rows, once, and gives it to its sub-batches that have none yet
     * (PHEE-529). bulk-processor rejects a file that mixes currencies; one that got through anyway leaves the
     * currency unset rather than picking one.
     */
    private void setCurrency(Batch batch, String batchId, List<Transaction> transactions) {
        if (batch == null || batch.getCurrency() != null) {
            return;
        }
        String currency = currencyOf(transactions);
        if (currency == null) {
            return;
        }
        batch.setCurrency(currency);
        if (batchId != null && batch.getSubBatchId() == null) {
            for (Batch subBatch : batchRepository.findAllByBatchIdAndSubBatchIdIsNotNull(batchId)) {
                if (subBatch.getCurrency() == null) {
                    subBatch.setCurrency(currency);
                    batchRepository.save(subBatch);
                }
            }
        }
    }

    /**
     * The rows' one currency, as an upper-case ISO 4217 code; null when no row has one, when they disagree, or when a
     * value isn't three letters (logged). The column is varchar(3): a longer value would fail the whole record group's
     * transaction, and the batch would never show completed.
     */
    static String currencyOf(List<Transaction> transactions) {
        Set<String> currencies = new TreeSet<>();
        for (Transaction transaction : transactions) {
            if (transaction.getCurrency() != null && !transaction.getCurrency().isBlank()) {
                currencies.add(transaction.getCurrency().trim().toUpperCase(Locale.ROOT));
            }
        }
        if (currencies.size() > 1) {
            LOG.warn("Batch file mixes currencies {}; the batch's currency is left unset", currencies);
            return null;
        }
        if (currencies.isEmpty()) {
            return null;
        }
        String currency = currencies.iterator().next();
        if (!ISO_CURRENCY.matcher(currency).matches()) {
            LOG.warn("Batch file's currency {} isn't an ISO 4217 code; the batch's currency is left unset", currency);
            return null;
        }
        return currency;
    }

    private static final Logger LOG = LoggerFactory.getLogger(InflightBatchManager.class);
    private static final Pattern ISO_CURRENCY = Pattern.compile("[A-Z]{3}");

    /**
     * bulk-processor rewrites the batch file as the batch runs (account lookup drops payees it can't find). A transfer
     * listed earlier and gone from the file at the end would stay open for good, which the bff counts as ongoing; it's
     * closed as failed (PHEE-520 review).
     */
    private void closeTransfersNotInFile(Long workflowInstanceKey, java.util.Set<String> inFile, Date completedAt) {
        for (Transfer open : transferRepository.findAllByWorkflowInstanceKeyAndCompletedAtIsNull(workflowInstanceKey)) {
            if (!inFile.contains(open.getTransactionId())) {
                open.setStatus(TransferStatus.FAILED);
                open.setCompletedAt(completedAt);
                open.setErrorInformation(NOT_IN_FINAL_FILE);
                transferRepository.save(open);
                logger.info("Transfer {} of batch workflow {} closed as failed: not in the final batch file", open.getTransactionId(),
                        workflowInstanceKey);
            }
        }
    }

    /**
     * Whether a sub-batch file's suffix names the payee DFSP. Party lookup splits a batch by payee DFSP
     * ({@code ..._sub-batch-bluebank.csv}); splitting by size numbers the sub-batches ({@code ..._sub-batch-1.csv}), and
     * that number was taken as the payee DFSP (PHEE-526).
     */
    static boolean isDfspSuffix(String suffix) {
        return suffix != null && !suffix.isBlank() && !suffix.chars().allMatch(Character::isDigit);
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    /** connector-bulk's variables with the paying bank's outcome of each handed-off row, by request ID (PHEE-486). */
    static final String STATUS_MAP = "requestIdStatusMap";
    static final String ERROR_MAP = "requestIdErrorMap";
    static final String PARTIES_MAP = "requestIdPartiesMap";

    /**
     * connector-bulk's variable naming the file in the bucket with those outcomes, {@code {"statuses", "errors",
     * "parties"}}: as variables, a large hand-off's didn't fit one Zeebe message (PHEE-486). The maps are still read
     * from workflows that sent them.
     */
    static final String OUTCOMES_FILE = "handOffOutcomesFile";

    /** bulk-processor's variable on a batch handed off to this bank: the programme batch it pays for (PHEE-486). */
    static final String PROGRAM_BATCH_ID = "programBatchId";

    /** Whether a row is CLOSEDLOOP: bulk-processor writes the mode as the intake file has it, in any case. */
    static boolean isClosedLoop(String paymentMode) {
        return PaymentModeEnum.CLOSED_LOOP.getValue().equalsIgnoreCase(paymentMode);
    }

    /**
     * What the paying bank reported for each row of a handed-off CLOSEDLOOP batch: its status and a failed row's reason,
     * by request ID, with the time the importer received them (PHEE-486).
     */
    record ClosedLoopOutcomes(Map<String, String> statuses, Map<String, String> errors, Map<String, Map<String, String>> parties, Long at) {
        static final ClosedLoopOutcomes NONE = new ClosedLoopOutcomes(Map.of(), Map.of(), Map.of(), null);

        ClosedLoopOutcomes(Map<String, String> statuses, Map<String, String> errors, Long at) {
            this(statuses, errors, Map.of(), at);
        }

        boolean hasParties(String requestId) {
            Map<String, String> row = parties.get(requestId);
            return row != null && !row.isEmpty();
        }

        /** The reported status, or null for a row with none, or one that isn't a status the transfer table has. */
        TransferStatus statusOf(String requestId) {
            String status = statuses.get(requestId);
            if (status == null) {
                return null;
            }
            return switch (status.trim().toUpperCase(Locale.ROOT)) {
                case "COMPLETED" -> TransferStatus.COMPLETED;
                case "FAILED" -> TransferStatus.FAILED;
                case "IN_PROGRESS" -> TransferStatus.IN_PROGRESS;
                default -> null;
            };
        }

        /**
         * Sets the row's outcome on the transfer. A row with none gets no status, no completion time and no error, so
         * the stored transfer keeps what it has: another workflow listing the same file, or the end of the batch, doesn't
         * reopen, close or make up the outcome of a row the paying bank hasn't reported.
         */
        void applyTo(Transfer transfer, String requestId) {
            TransferStatus status = statusOf(requestId);
            transfer.setStatus(status);
            transfer.setErrorInformation(status == TransferStatus.FAILED ? errors.get(requestId) : null);
            boolean ended = status == TransferStatus.COMPLETED || status == TransferStatus.FAILED;
            transfer.setCompletedAt(ended && at != null ? new Date(at) : null);
            // the payment the paying bank made: on-us there, from the programme's account at that bank. Not this bank
            // paying the payee's bank, which a CLOSEDLOOP payment never is; until it reports, no payer is claimed
            Map<String, String> row = parties.getOrDefault(requestId, Map.of());
            transfer.setPayerDfspId(row.get("payerDfspId"));
            transfer.setPayerPartyId(row.get("payerPartyId"));
            transfer.setPayerPartyIdType(row.get("payerPartyIdType"));
            if (row.get("payeeDfspId") != null) {
                transfer.setPayeeDfspId(row.get("payeeDfspId"));
            }
            transfer.setPayeePartyId(row.get("payeePartyId"));
            transfer.setPayeePartyIdType(row.get("payeePartyIdType"));
        }
    }

    /** The outcomes in the workflow's stored variables; none when it has none (it isn't a hand-off). */
    private ClosedLoopOutcomes storedOutcomes(Long workflowInstanceKey) {
        Optional<Variable> file = storedRow(workflowInstanceKey, OUTCOMES_FILE);
        if (file.isPresent()) {
            // unreadable now: the retry of the file records them when it can be read
            return outcomesFromFile(file.get().getValue(), file.get().getTimestamp()).orElse(ClosedLoopOutcomes.NONE);
        }
        Optional<Variable> statuses = storedRow(workflowInstanceKey, STATUS_MAP);
        if (statuses.isEmpty()) {
            return ClosedLoopOutcomes.NONE;
        }
        return new ClosedLoopOutcomes(stringMap(statuses.get().getValue()),
                storedRow(workflowInstanceKey, ERROR_MAP).map(v -> stringMap(v.getValue())).orElse(Map.of()),
                storedRow(workflowInstanceKey, PARTIES_MAP).map(v -> partiesMap(v.getValue())).orElse(Map.of()), statuses.get().getTimestamp());
    }

    /**
     * Records the paying bank's outcome of a handed-off CLOSEDLOOP batch's rows, when connector-bulk's
     * {@code requestIdStatusMap} or {@code requestIdErrorMap} arrives: the rows are listed again from the batch file with
     * them, so each transfer is written once more with its own outcome (PHEE-486). The record's value isn't stored yet,
     * so it's taken from the record; the other map from what is stored.
     */
    public void recordClosedLoopOutcomes(Long workflowInstanceKey, String variableName, String value, Long timestamp) {
        ClosedLoopOutcomes outcomes;
        if (STATUS_MAP.equals(variableName)) {
            Map<String, String> errors = storedRow(workflowInstanceKey, ERROR_MAP).map(v -> stringMap(v.getValue())).orElse(Map.of());
            Map<String, Map<String, String>> parties = storedRow(workflowInstanceKey, PARTIES_MAP).map(v -> partiesMap(v.getValue()))
                    .orElse(Map.of());
            outcomes = new ClosedLoopOutcomes(stringMap(value), errors, parties, timestamp);
        } else {
            ClosedLoopOutcomes stored = storedOutcomes(workflowInstanceKey);
            outcomes = ERROR_MAP.equals(variableName)
                    ? new ClosedLoopOutcomes(stored.statuses(), stringMap(value), stored.parties(), stored.at())
                    : new ClosedLoopOutcomes(stored.statuses(), stored.errors(), partiesMap(value), stored.at());
        }
        if (outcomes.statuses().isEmpty()) {
            return;
        }
        if (!updateTransferTableForBatch(null, workflowInstanceKey, null, outcomes)) {
            logger.warn("Batch workflow {}: the paying bank's outcomes arrived, but the batch file couldn't be read; not recorded",
                    workflowInstanceKey);
        }
    }

    /** An outcomes file not read yet, retried by {@link OutcomeFileRetry} (PHEE-486). */
    public record PendingOutcomes(String file, Long timestamp, String tenant, int attempts) {}

    private final java.util.concurrent.ConcurrentMap<Long, PendingOutcomes> pendingOutcomes = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * Records the paying bank's outcomes when connector-bulk's {@code handOffOutcomesFile} arrives: the rows are listed
     * again from the batch file with the outcomes read from that file (PHEE-486). A file, or batch file, that can't be
     * read now is kept for {@link OutcomeFileRetry}: the record is processed once, and a short outage of the store lost
     * the outcomes for good, leaving the rows ongoing.
     */
    public void recordClosedLoopOutcomesFile(Long workflowInstanceKey, String value, Long timestamp) {
        String tenant = ThreadLocalContextUtil.getTenantName();
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            if (recordOutcomesFile(workflowInstanceKey, value, timestamp)) {
                pendingOutcomes.remove(workflowInstanceKey);
            } else {
                keepPending(workflowInstanceKey, value, timestamp, tenant);
            }
            return;
        }
        // The rows are written in the caller's transaction, so the file is done with only once that commits. Decided
        // after completion, registered before the work: a read that fails, a write that throws, and a rollback at commit
        // all keep the file for the retry and count one attempt (PHEE-500 review).
        boolean[] recorded = { false };
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {

            @Override
            public void afterCompletion(int status) {
                if (status == STATUS_COMMITTED && recorded[0]) {
                    pendingOutcomes.computeIfPresent(workflowInstanceKey, (key, earlier) -> earlier.file().equals(value) ? null : earlier);
                } else {
                    keepPending(workflowInstanceKey, value, timestamp, tenant);
                }
            }
        });
        recorded[0] = recordOutcomesFile(workflowInstanceKey, value, timestamp);
    }

    private void keepPending(Long workflowInstanceKey, String value, Long timestamp, String tenant) {
        // a newer outcomes file for the workflow, recorded meanwhile, isn't replaced by this older one
        pendingOutcomes.compute(workflowInstanceKey, (key, earlier) -> {
            if (earlier == null) {
                return new PendingOutcomes(value, timestamp, tenant, 1);
            }
            if (!earlier.file().equals(value)) {
                return earlier;
            }
            return new PendingOutcomes(value, timestamp, earlier.tenant(), earlier.attempts() + 1);
        });
        logger.warn("Batch workflow {}: the paying bank's outcomes ({}) couldn't be recorded yet; tried again shortly", workflowInstanceKey,
                value);
    }

    /** The outcomes files not read yet, by batch workflow. */
    public java.util.Map<Long, PendingOutcomes> pendingOutcomes() {
        return java.util.Map.copyOf(pendingOutcomes);
    }

    /** Stops retrying a workflow's outcomes file. */
    public void abandonPendingOutcomes(Long workflowInstanceKey) {
        pendingOutcomes.remove(workflowInstanceKey);
    }

    /** @return whether the outcomes were recorded, or there were none to record; false when a file couldn't be read */
    private boolean recordOutcomesFile(Long workflowInstanceKey, String value, Long timestamp) {
        Optional<ClosedLoopOutcomes> outcomes = outcomesFromFile(value, timestamp);
        if (outcomes.isEmpty()) {
            return false;
        }
        if (outcomes.get().statuses().isEmpty()) {
            logger.warn("Batch workflow {}: the paying bank's file {} has no outcomes; nothing recorded", workflowInstanceKey, value);
            return true;
        }
        return updateTransferTableForBatch(null, workflowInstanceKey, null, outcomes.get());
    }

    /**
     * The outcomes in the named file in the bucket: none for no file named, empty when it can't be downloaded or read
     * (logged).
     */
    private Optional<ClosedLoopOutcomes> outcomesFromFile(String value, Long timestamp) {
        if (value == null || strip(value).isBlank()) {
            return Optional.of(ClosedLoopOutcomes.NONE);
        }
        String name = strip(value);
        String localPath = fileTransferService.downloadFile(name, applicationProperties.bucketName());
        if (localPath == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(parseOutcomes(java.nio.file.Files.readString(java.nio.file.Path.of(localPath)), timestamp));
        } catch (java.io.IOException e) {
            logger.error("Could not read the paying bank's outcomes file {}: {}", name, e.toString());
            return Optional.empty();
        } finally {
            new java.io.File(localPath).delete();
        }
    }

    /** The outcomes file's content, {@code {"statuses", "errors", "parties"}}; none for anything else (logged). */
    static ClosedLoopOutcomes parseOutcomes(String json, Long timestamp) {
        try {
            JsonNode node = json == null ? null : JSON.readTree(json);
            if (node == null || !node.isObject()) {
                LOG.error("The paying bank's outcomes file isn't a JSON object, not recorded");
                return ClosedLoopOutcomes.NONE;
            }
            return new ClosedLoopOutcomes(stringMap(String.valueOf(node.get("statuses"))), stringMap(String.valueOf(node.get("errors"))),
                    partiesMap(String.valueOf(node.get("parties"))), timestamp);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            LOG.error("The paying bank's outcomes file isn't JSON, not recorded: {}", e.getMessage());
            return ClosedLoopOutcomes.NONE;
        }
    }

    /** Why a CLOSEDLOOP row is closed as failed when its batch workflow fails before the paying bank reports it. */
    static final String NO_OUTCOME = "No outcome from the paying bank";

    /**
     * Closes as FAILED the CLOSEDLOOP rows of a batch workflow that ended at a failure without the paying bank reporting
     * them: no outcome will come, and they would stay ongoing (PHEE-486). The reason says so, with the workflow's
     * failure. An outcome that still arrives later replaces it.
     */
    public void closeUnreportedClosedLoopRows(Long workflowInstanceKey, Long timestamp, String failure) {
        Date when = timestamp == null ? new Date() : new Date(timestamp);
        String reason = failure == null || failure.isBlank() ? NO_OUTCOME : NO_OUTCOME + " (" + failure + ")";
        for (Transfer open : transferRepository.findAllByWorkflowInstanceKeyAndCompletedAtIsNull(workflowInstanceKey)) {
            if (open.getStatus() == null || open.getStatus() == TransferStatus.IN_PROGRESS || open.getStatus() == TransferStatus.UNKNOWN) {
                open.setStatus(TransferStatus.FAILED);
                open.setCompletedAt(when);
                open.setErrorInformation(reason);
                transferRepository.save(open);
                logger.info("Transfer {} of failed batch workflow {} closed as failed: no outcome from the paying bank",
                        open.getTransactionId(), workflowInstanceKey);
            }
        }
    }

    /** The file's row without its payee, to put back only when nothing is stored for it. */
    private static Transfer withoutPayee(Transfer transfer) {
        Transfer payee = new Transfer();
        payee.setPayeePartyId(transfer.getPayeePartyId());
        payee.setPayeePartyIdType(transfer.getPayeePartyIdType());
        transfer.setPayeePartyId(null);
        transfer.setPayeePartyIdType(null);
        return payee;
    }

    /** A JSON object of JSON objects of strings, by request ID; empty for anything else. */
    static Map<String, Map<String, String>> partiesMap(String json) {
        Map<String, Map<String, String>> map = new HashMap<>();
        try {
            JsonNode node = json == null ? null : JSON.readTree(json);
            if (node != null && node.isObject()) {
                node.fields().forEachRemaining(e -> map.put(e.getKey(), e.getValue().isObject() ? stringMap(e.getValue().toString()) : Map.of()));
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            LOG.error("The paying bank's parties aren't a JSON object, not recorded: {}", e.getMessage());
        }
        return map;
    }

    /** A JSON object of strings; empty for anything else. */
    static Map<String, String> stringMap(String json) {
        Map<String, String> map = new HashMap<>();
        try {
            JsonNode node = json == null ? null : JSON.readTree(json);
            if (node != null && node.isObject()) {
                node.fields().forEachRemaining(e -> map.put(e.getKey(), e.getValue().isNull() ? null : e.getValue().asText()));
            }
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            // the outcomes are lost and the rows stay ongoing: an error, so it is seen
            LOG.error("The paying bank's outcomes aren't a JSON object, not recorded: {}", e.getMessage());
        }
        return map;
    }

    /**
     * Records the payees bulk-processor's batch account lookup left out (its {@code rejectedPayees} variable, a JSON
     * list) as FAILED transfers of the batch, so the batch's figures count them (PHEE-542). Each is keyed on
     * its request ID within the batch, so a replayed record updates the same row; the record's own timestamp dates it,
     * so a replay doesn't move the times. Nothing is written while the batch ID isn't known: a lookup without one would
     * match unrelated rows that have no batch.
     */
    public void recordRejectedPayees(Long workflowInstanceKey, String json, Long timestamp) {
        String batchId = getBatchId(workflowInstanceKey);
        if (batchId == null || batchId.isBlank()) {
            // expected when it's set at process start (PHEE-490): recorded when the batch ID arrives
            logger.debug("Batch workflow {}: rejectedPayees arrived before its batchId; recorded when the batch ID arrives",
                    workflowInstanceKey);
            return;
        }
        Date when = timestamp == null ? new Date() : new Date(timestamp);
        List<Transfer> transfers = rejectedPayeeTransfers(json, batchId, workflowInstanceKey, when, ThreadLocalContextUtil.getTenantName());
        for (Transfer transfer : transfers) {
            // the row the batch file listed under the batch, if it did, else one already filed where the payee's rejection
            // says: a row rejected before a CLOSEDLOOP hand-off moves from the batch to its sub-batch (PHEE-486)
            transferRepository.save(updatedExistingRecord(transfer, batchId));
        }
        if (!transfers.isEmpty()) {
            logger.info("Batch workflow {}: {} rejected rows recorded as failed", workflowInstanceKey, transfers.size());
        }
    }

    /**
     * Records a {@code rejectedPayees} value that arrived before the batch ID, once the batch ID is known. At process
     * start Zeebe creates the variables in no fixed order, so a value set then (the rows bulk-processor's intake checks
     * left out, PHEE-490) could come first and was dropped. The value is read from the stored variables, so this also
     * works after a restart; recording it again is harmless, since each row is keyed on its request ID.
     */
    public void recordStoredRejectedPayees(Long workflowInstanceKey) {
        storedRow(workflowInstanceKey, "rejectedPayees")
                .ifPresent(v -> recordRejectedPayees(workflowInstanceKey, v.getValue(), v.getTimestamp()));
    }

    /** The FAILED transfers for a {@code rejectedPayees} value; none for a value that isn't a list of them. */
    static List<Transfer> rejectedPayeeTransfers(String json, String batchId, Long workflowInstanceKey, Date when, String payerDfspId) {
        List<Transfer> transfers = new ArrayList<>();
        JsonNode list;
        try {
            list = JSON.readTree(json);
        } catch (Exception e) {
            LoggerFactory.getLogger(InflightBatchManager.class).warn("rejectedPayees of batch workflow {} isn't JSON: {}",
                    workflowInstanceKey, e.getMessage());
            return transfers;
        }
        if (list == null || !list.isArray()) {
            return transfers;
        }
        for (JsonNode payee : list) {
            String requestId = payee.path("instructionID").asText(null);
            if (requestId == null || requestId.isBlank()) {
                continue;
            }
            Transfer transfer = new Transfer();
            transfer.setTransactionId(requestId);
            transfer.setClientCorrelationId(requestId);
            transfer.setWorkflowInstanceKey(workflowInstanceKey);
            // a row rejected when its sub-batch was checked before a CLOSEDLOOP hand-off is the sub-batch's: under the
            // batch it was counted twice, there and in the sub-batch's figures (PHEE-486)
            String subBatchId = payee.path("subBatchId").asText(null);
            transfer.setBatchId(subBatchId == null || subBatchId.isBlank() ? batchId : subBatchId);
            transfer.setStatus(TransferStatus.FAILED);
            transfer.setPayerDfspId(payerDfspId);
            transfer.setPayeePartyId(payee.path("payeeFunctionalID").asText(null));
            transfer.setErrorInformation((payee.path("status").asText("") + " " + payee.path("reasonCode").asText("") + ": "
                    + payee.path("failureReason").asText("")).trim());
            String amount = payee.path("amount").asText(null);
            if (amount != null && !amount.isBlank()) {
                try {
                    transfer.setAmount(new BigDecimal(amount.trim()));
                } catch (NumberFormatException e) {
                    LoggerFactory.getLogger(InflightBatchManager.class).warn("Rejected payee {} has an unreadable amount", requestId);
                }
            }
            transfer.setCurrency(payee.path("currency").asText(null));
            transfer.setStartedAt(when);
            transfer.setCompletedAt(when);
            transfers.add(transfer);
        }
        return transfers;
    }

    public Transfer updatedExistingRecord(Transfer transfer, String batchId) {
        // Attempt to find an existing transfer with the provided batchId
        Optional<Transfer> existingTransferOpt = transferRepository.findByTransactionIdAndBatchId(transfer.getTransactionId(), batchId);

        // If not found, attempt to find with the transfer's own batchId
        Transfer existingTransfer = existingTransferOpt.orElseGet(() ->
                transferRepository.findByTransactionIdAndBatchId(transfer.getTransactionId(), transfer.getBatchId())
                        .orElse(null));

        // If still not found, return the original transfer
        if (existingTransfer == null) {
            return transfer;
        }

        // If found, update the existing transfer with the provided transfer's details and return
        return updateTransfer(existingTransfer, transfer);
    }

    /**
     * Copies what the batch file says onto the stored transfer. A field the file leaves empty doesn't clear one
     * that's set (PHEE-523: every field was copied, nulls included, so one pass could wipe what another had
     * set). The error information is cleared when the transfer is no longer failed. The client correlation ID keeps
     * its first value.
     */
    public Transfer updateTransfer(Transfer transfer1, Transfer transfer2) {
        copy(transfer2.getWorkflowInstanceKey(), transfer1::setWorkflowInstanceKey);
        copy(transfer2.getTransactionId(), transfer1::setTransactionId);
        copy(transfer2.getStartedAt(), transfer1::setStartedAt);
        copy(transfer2.getCompletedAt(), transfer1::setCompletedAt);
        copy(transfer2.getStatus(), transfer1::setStatus);
        copy(transfer2.getStatusDetail(), transfer1::setStatusDetail);
        copy(transfer2.getPayeeDfspId(), transfer1::setPayeeDfspId);
        copy(transfer2.getPayeePartyId(), transfer1::setPayeePartyId);
        copy(transfer2.getPayeePartyIdType(), transfer1::setPayeePartyIdType);
        copy(transfer2.getPayeeFee(), transfer1::setPayeeFee);
        copy(transfer2.getPayeeFeeCurrency(), transfer1::setPayeeFeeCurrency);
        copy(transfer2.getPayeeQuoteCode(), transfer1::setPayeeQuoteCode);
        copy(transfer2.getPayerDfspId(), transfer1::setPayerDfspId);
        copy(transfer2.getPayerPartyId(), transfer1::setPayerPartyId);
        copy(transfer2.getPayerPartyIdType(), transfer1::setPayerPartyIdType);
        copy(transfer2.getPayerFee(), transfer1::setPayerFee);
        copy(transfer2.getPayerFeeCurrency(), transfer1::setPayerFeeCurrency);
        copy(transfer2.getPayerQuoteCode(), transfer1::setPayerQuoteCode);
        copy(transfer2.getAmount(), transfer1::setAmount);
        copy(transfer2.getCurrency(), transfer1::setCurrency);
        copy(transfer2.getDirection(), transfer1::setDirection);
        // an error belongs to a failure: a transfer that isn't failed any more loses the old reason
        if (transfer2.getStatus() != null && transfer2.getStatus() != TransferStatus.FAILED && transfer2.getErrorInformation() == null) {
            transfer1.setErrorInformation(null);
        } else {
            copy(transfer2.getErrorInformation(), transfer1::setErrorInformation);
        }
        copy(transfer2.getBatchId(), transfer1::setBatchId);
        if (transfer1.getClientCorrelationId() == null) {
            transfer1.setClientCorrelationId(transfer2.getClientCorrelationId());
        }
        return transfer1;
    }

    private static <T> void copy(T value, java.util.function.Consumer<T> setter) {
        if (value != null) {
            setter.accept(value);
        }
    }

    public void updateTransferTableWithFailedTransaction(Long workflowInstanceKey, String filename) {
            logger.debug("Filename {}", filename);
            if (filename == null) {
                return;
            }
            filename = strip(filename);
            String localFilePath = fileTransferService.downloadFile(filename, applicationProperties.bucketName());
            List<Transaction> transactionList = localFilePath == null ? null : csvFileService.getTransactionList(localFilePath);
            if (transactionList == null) {
                // it threw an NPE here, so the duplicates were never marked FAILED (PHEE-520 review)
                logger.error("Could not read the failed-transaction file {} of batch workflow {}", filename, workflowInstanceKey);
                return;
            }
            for (Transaction transaction : transactionList) {
                Transfer transfer = BatchFormatToTransferMapper.mapToTransferEntity(transaction);
                transfer.setStatus(TransferStatus.FAILED);
                transfer.setWorkflowInstanceKey(workflowInstanceKey);;
                String batchId = getBatchId(workflowInstanceKey);
                if(transaction.getBatchId() == null || transaction.getBatchId().isEmpty())
                {
                    transfer.setBatchId(batchId);
                }else {
                    transfer.setBatchId(transaction.getBatchId());
                }
                transfer.setStartedAt(new Date());
                transfer.setCompletedAt(new Date());
                transfer.setErrorInformation(transaction.getNote());
                transfer.setClientCorrelationId(UUID.randomUUID().toString());
                transfer.setTransactionId(transaction.getRequestId());
                logger.debug("Inserting failed txn: {}", transfer);
                logger.debug("Inserting failed txn with note: {}", transaction.getNote());
                transfer = updatedExistingRecord(transfer, batchId);
                transferRepository.save(transfer);
            }
        }

    /**
     * The workflow's batch file name: from memory, or, after an importer restart has emptied it, from the workflow's
     * own {@code filename} variable (PHEE-522, PHEE-527). Not the batch row's requestFile: a sub-batch workflow
     * shares its parent's row, and writes its own file name there.
     */
    public String getBatchFileName(Long workflowKey) {
        InflightBatch inflight = inflightBatches.getIfPresent(workflowKey);
        if (inflight != null && inflight.fileName() != null) {
            return inflight.fileName();
        }
        String stored = storedVariable(workflowKey, "filename");
        if (stored != null) {
            logger.info("Batch workflow {}: file name {} taken from its stored variable", workflowKey, stored);
            storeBatchFileName(workflowKey, stored);
        }
        return stored;
    }

    public void storeBatchId(Long workflowKey, String batchId) {
        inflightBatches.asMap().merge(workflowKey, new InflightBatch(null, batchId, false), (old, added) -> old.withBatchId(batchId));
    }

    /** The workflow's batch ID: from memory, or from its stored {@code batchId} variable (PHEE-527). */
    public String getBatchId(Long workflowKey) {
        InflightBatch inflight = inflightBatches.getIfPresent(workflowKey);
        if (inflight != null && inflight.batchId() != null) {
            return inflight.batchId();
        }
        String stored = storedVariable(workflowKey, "batchId");
        if (stored != null) {
            storeBatchId(workflowKey, stored);
        }
        return stored;
    }

    private String storedVariable(Long workflowKey, String name) {
        return storedRow(workflowKey, name).map(Variable::getValue).orElse(null);
    }

    /** The newest stored row of the workflow's variable, if it has a value. */
    private Optional<Variable> storedRow(Long workflowKey, String name) {
        if (variableRepository == null || workflowKey == null) {
            return Optional.empty();
        }
        return variableRepository.findFirstByWorkflowInstanceKeyAndNameOrderByTimestampDesc(workflowKey, name)
                .filter(v -> v.getValue() != null && !v.getValue().isBlank() && !"null".equals(v.getValue()));
    }

    public void storeBatchFileName(Long workflowKey, String filename) {
        inflightBatches.asMap().merge(workflowKey, new InflightBatch(filename, null, false), (old, added) -> old.withFileName(filename));
    }
}
