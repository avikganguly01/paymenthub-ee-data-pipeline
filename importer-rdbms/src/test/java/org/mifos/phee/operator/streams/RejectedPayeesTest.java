package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.math.BigDecimal;
import org.mifos.phee.operator.entity.variable.Variable;
import org.mifos.phee.operator.entity.variable.VariableRepository;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.mifos.phee.operator.config.properties.InflightBatchProperties;
import java.util.Optional;
import java.util.Map;
import java.util.HashMap;
import java.time.Duration;
import java.lang.reflect.Proxy;
import java.lang.reflect.Field;
import java.util.Date;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferStatus;

/** Payees bulk-processor's account lookup left out become failed transfers of the batch (PHEE-542). */
class RejectedPayeesTest {

    private static final String JSON = "[{\"instructionID\":\"r2\",\"payeeFunctionalID\":\"0423999999\",\"status\":\"RJCT\","
            + "\"reasonCode\":\"AC03\",\"failureReason\":\"The payee is not registered in the account mapper\",\"amount\":\"16\","
            + "\"currency\":\"USD\"}]";

    @Test
    void eachRejectedPayeeIsAFailedTransferOfTheBatch() {
        List<Transfer> transfers = InflightBatchManager.rejectedPayeeTransfers(JSON, "batch-1", 42L, new Date(0), "redbank");

        assertEquals(1, transfers.size());
        Transfer t = transfers.get(0);
        assertEquals("r2", t.getTransactionId());
        assertEquals("batch-1", t.getBatchId());
        assertEquals(TransferStatus.FAILED, t.getStatus());
        assertEquals("0423999999", t.getPayeePartyId());
        assertEquals(new BigDecimal("16"), t.getAmount());
        assertEquals("USD", t.getCurrency());
        assertEquals("RJCT AC03: The payee is not registered in the account mapper", t.getErrorInformation());
        assertEquals(42L, t.getWorkflowInstanceKey());
        assertEquals("redbank", t.getPayerDfspId());
        assertEquals(new Date(0), t.getStartedAt());
    }

    @Test
    void aValueThatIsntAListOfThemRecordsNothing() {
        assertTrue(InflightBatchManager.rejectedPayeeTransfers("not json", "b", 1L, new Date(), "x").isEmpty());
        assertTrue(InflightBatchManager.rejectedPayeeTransfers("{}", "b", 1L, new Date(), "x").isEmpty());
        assertTrue(InflightBatchManager.rejectedPayeeTransfers("[{\"payeeFunctionalID\":\"x\"}]", "b", 1L, new Date(), "x").isEmpty());
    }

    /** An in-memory TransferRepository: save and findByTransactionIdAndBatchId, keyed as the importer keys them. */
    private static TransferRepository transfers(Map<String, Transfer> rows) {
        return (TransferRepository) Proxy.newProxyInstance(TransferRepository.class.getClassLoader(),
                new Class<?>[] { TransferRepository.class }, (proxy, method, args) -> switch (method.getName()) {
                    case "save" -> {
                        Transfer t = (Transfer) args[0];
                        rows.put(t.getTransactionId() + "|" + t.getBatchId(), t);
                        yield t;
                    }
                    case "findByTransactionIdAndBatchId" -> Optional.ofNullable(rows.get(args[0] + "|" + args[1]));
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }

    private static InflightBatchManager manager(Map<String, Transfer> rows) throws Exception {
        InflightBatchManager manager = new InflightBatchManager(new InflightBatchProperties(Duration.ofMinutes(10), 100L));
        Field repository = InflightBatchManager.class.getDeclaredField("transferRepository");
        repository.setAccessible(true);
        repository.set(manager, transfers(rows));
        return manager;
    }

    @Test
    void aReplayedRecordUpdatesTheSameRow_andKeepsTheRecordsTime() throws Exception {
        Map<String, Transfer> rows = new HashMap<>();
        InflightBatchManager manager = manager(rows);
        manager.storeBatchId(42L, "batch-1");

        manager.recordRejectedPayees(42L, JSON, 1_000L);
        manager.recordRejectedPayees(42L, JSON, 1_000L);

        assertEquals(1, rows.size());
        assertEquals(new Date(1_000L), rows.values().iterator().next().getStartedAt());
    }

    @Test
    void nothingIsWrittenBeforeTheBatchIdIsKnown() throws Exception {
        Map<String, Transfer> rows = new HashMap<>();
        InflightBatchManager manager = manager(rows);
        Field variables = InflightBatchManager.class.getDeclaredField("variableRepository");
        variables.setAccessible(true);
        variables.set(manager, Proxy.newProxyInstance(VariableRepository.class.getClassLoader(),
                new Class<?>[] { VariableRepository.class }, (proxy, method, args) -> Optional.empty()));

        manager.recordRejectedPayees(43L, JSON, 1_000L);

        assertTrue(rows.isEmpty());
    }

    /** PHEE-490: a value set at process start can come before the batch ID; it is recorded once the batch ID is known. */
    @Test
    void aValueThatCameBeforeTheBatchIdIsRecordedWhenTheBatchIdArrives() throws Exception {
        Map<String, Transfer> rows = new HashMap<>();
        InflightBatchManager manager = manager(rows);
        Variable stored = new Variable().withWorkflowInstanceKey(44L).withName("rejectedPayees").withValue(JSON).withTimestamp(2_000L);
        Field variables = InflightBatchManager.class.getDeclaredField("variableRepository");
        variables.setAccessible(true);
        variables.set(manager, Proxy.newProxyInstance(VariableRepository.class.getClassLoader(),
                new Class<?>[] { VariableRepository.class }, (proxy, method, args) -> "rejectedPayees".equals(args[1])
                        ? Optional.of(stored) : Optional.empty()));

        manager.recordRejectedPayees(44L, JSON, 2_000L);
        assertTrue(rows.isEmpty());

        manager.storeBatchId(44L, "batch-4");
        manager.recordStoredRejectedPayees(44L);

        assertEquals(1, rows.size());
        Transfer t = rows.values().iterator().next();
        assertEquals("batch-4", t.getBatchId());
        assertEquals(new Date(2_000L), t.getStartedAt());
    }

    @Test
    void noStoredValueRecordsNothing() throws Exception {
        Map<String, Transfer> rows = new HashMap<>();
        InflightBatchManager manager = manager(rows);
        Field variables = InflightBatchManager.class.getDeclaredField("variableRepository");
        variables.setAccessible(true);
        variables.set(manager, Proxy.newProxyInstance(VariableRepository.class.getClassLoader(),
                new Class<?>[] { VariableRepository.class }, (proxy, method, args) -> Optional.empty()));
        manager.storeBatchId(45L, "batch-5");

        manager.recordStoredRejectedPayees(45L);

        assertTrue(rows.isEmpty());
    }

    @Test
    void aRowRejectedBeforeACLOSEDLOOPHandOffIsFiledUnderItsSubBatch() {
        // PHEE-486: under the batch it was counted twice, there and in the sub-batch's figures
        List<Transfer> transfers = InflightBatchManager.rejectedPayeeTransfers("[{\"instructionID\":\"r1\",\"status\":\"RJCT\","
                + "\"reasonCode\":\"AM04\",\"failureReason\":\"short\",\"amount\":\"10\",\"currency\":\"USD\","
                + "\"subBatchId\":\"sub-1\"},{\"instructionID\":\"r2\",\"reasonCode\":\"AC03\"}]", "batch-1", 42L, new Date(0), "greenbank");

        assertEquals("sub-1", transfers.get(0).getBatchId());
        assertEquals("RJCT AM04: short", transfers.get(0).getErrorInformation());
        assertEquals("batch-1", transfers.get(1).getBatchId());
    }

    @Test
    void aRowTheBatchFileListedUnderTheBatchMovesToItsSubBatchWhenRejectedBeforeTheHandOff() throws Exception {
        // PHEE-486 review: looked up under the sub-batch only, the listed row stayed ongoing beside a new failed one
        Map<String, Transfer> rows = new HashMap<>();
        InflightBatchManager manager = manager(rows);
        manager.storeBatchId(42L, "batch-1");
        Transfer listed = new Transfer();
        listed.setTransactionId("r1");
        listed.setBatchId("batch-1");
        listed.setStatus(TransferStatus.IN_PROGRESS);
        rows.put("r1|batch-1", listed);

        manager.recordRejectedPayees(42L, "[{\"instructionID\":\"r1\",\"status\":\"RJCT\",\"reasonCode\":\"AM04\","
                + "\"failureReason\":\"short\",\"subBatchId\":\"sub-1\"}]", 1_000L);

        assertTrue(rows.values().stream().allMatch(t -> t == listed), "one row, the listed one, updated in place");
        assertEquals("sub-1", listed.getBatchId());
        assertEquals(TransferStatus.FAILED, listed.getStatus());
    }
}
