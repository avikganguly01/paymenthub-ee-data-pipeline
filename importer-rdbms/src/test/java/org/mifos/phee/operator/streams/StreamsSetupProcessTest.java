package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.jayway.jsonpath.DocumentContext;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.streams.failure.ImportFailures;
import org.mifos.phee.operator.streams.failure.ImportProcessor;
import org.mifos.phee.operator.config.TransferTransformerConfig;
import org.mifos.phee.operator.entity.tenant.ThreadLocalContextUtil;
import org.mifos.phee.operator.tenants.TenantsService;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * PHEE-500 review: each record is imported in one transaction with nothing caught inside it, so a record that fails
 * part-way is rolled back, not committed half-done; a record that isn't JSON is skipped instead of stopping the stream;
 * and the tenant is cleared whatever happens.
 */
class StreamsSetupProcessTest {

    private static final String VARIABLE_RECORD = """
            {"valueType":"VARIABLE","timestamp":1796770206000,"value":{"bpmnProcessId":"PayerFundTransfer-greenbank",
             "processDefinitionKey":2251799813685249,"processInstanceKey":2251799813685250,"bpmnElementType":null,"elementId":null,"name":"amount","value":"1"}}""";

    private static final DataSource TENANT = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(),
            new Class<?>[] { DataSource.class }, (proxy, method, args) -> null);

    private final List<String> outcomes = new ArrayList<>();
    private final List<String> tenantsSeen = new ArrayList<>();
    private StreamsSetup setup;
    private RuntimeException variableFailure;
    private boolean unknownTenant;
    private RuntimeException rollbackFailure;

    @BeforeEach
    void setUp() throws ReflectiveOperationException {
        setup = new StreamsSetup();
        set(setup, "tenantsService", new TenantsService() {

            @Override
            public DataSource getTenantDataSource(String tenantIdentifier) {
                tenantsSeen.add(tenantIdentifier);
                return unknownTenant ? null : TENANT;
            }
        });
        TransferTransformerConfig flows = new TransferTransformerConfig();
        TransferTransformerConfig.Flow flow = new TransferTransformerConfig.Flow();
        flow.setName("PayerFundTransfer");
        flow.setType("TRANSFER");
        flows.setFlows(List.of(flow));
        set(setup, "transferTransformerConfig", flows);
        set(setup, "transactionTemplate", new TransactionTemplate(new RecordingTransactions()));
        set(setup, "recordParser", new RecordParser() {

            @Override
            public List<Object> processVariable(DocumentContext recordDocument, String bpmn, Long workflowInstanceKey, Long workflowKey,
                    Long timestamp, String flowType, DocumentContext sample) {
                if (variableFailure != null) {
                    throw variableFailure;
                }
                return List.of();
            }
        });
    }

    @Test
    void aRecordThatImportsIsCommitted() {
        setup.importRecord("1-10", VARIABLE_RECORD, new ImportProcessor.ImportDetails());

        assertEquals(List.of("commit"), outcomes);
        assertEquals(List.of("greenbank"), tenantsSeen);
        assertNull(ThreadLocalContextUtil.getTenant());
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    @Test
    void aRecordThatFailsPartWayIsRolledBackNotCommittedAndTheTenantIsCleared() {
        variableFailure = new IllegalStateException("transfer saved, then the variable failed");

        // PHEE-554: the failure is thrown, for ImportProcessor to retry or dead-letter, not swallowed
        assertThrows(IllegalStateException.class, () -> setup.importRecord("1-11", VARIABLE_RECORD, new ImportProcessor.ImportDetails()));

        assertEquals(List.of("rollback"), outcomes);
        assertNull(ThreadLocalContextUtil.getTenant());
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    /**
     * PHEE-554, seen on Gazelle: MySQL restarted while a record was importing. The record failed on the lost connection
     * (transient), then the rollback failed too, on the closed connection, with no SQLState. The rollback's failure used
     * to replace the record's, so the record was dead-lettered instead of retried.
     */
    @Test
    void whenTheRollbackFailsTooTheRecordsOwnFailureIsThrownSoItIsRetried() {
        variableFailure = new IllegalStateException("query failed", new SQLException("Server shutdown in progress", "08S01", 1053));
        rollbackFailure = new IllegalStateException("rollback failed", new SQLException("Connection is closed"));

        RuntimeException thrown = assertThrows(RuntimeException.class,
                () -> setup.importRecord("1-14", VARIABLE_RECORD, new ImportProcessor.ImportDetails()));

        assertSame(variableFailure, thrown);
        assertSame(rollbackFailure, thrown.getSuppressed()[0]);
        assertTrue(ImportFailures.isTransient(thrown));
        assertEquals(List.of("rollback"), outcomes);
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    @Test
    void aRecordThatIsntJsonFailsBeforeAnyTransaction() {
        assertThrows(RuntimeException.class, () -> setup.importRecord("1-12", "not json {", new ImportProcessor.ImportDetails()));

        assertEquals(List.of(), outcomes);
        assertNull(ThreadLocalContextUtil.getTenant());
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    @Test
    void aTenantWithNoDatabaseIsAFailureNotANullDataSource() {
        unknownTenant = true;

        IllegalStateException thrown = assertThrows(IllegalStateException.class,
                () -> setup.importRecord("1-13", VARIABLE_RECORD, new ImportProcessor.ImportDetails()));

        assertEquals("No database is configured for tenant greenbank", thrown.getMessage());
        assertEquals(List.of(), outcomes);
        assertNull(ThreadLocalContextUtil.getTenant());
    }

    /** PHEE-554: a JOB record imported twice (a replaced thread, a replay) leaves one task row, not two. */
    @Test
    void aTaskImportedTwiceIsStoredOnce() throws ReflectiveOperationException {
        List<org.mifos.phee.operator.entity.task.Task> saved = new ArrayList<>();
        set(setup, "taskRepository", java.lang.reflect.Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { org.mifos.phee.operator.entity.task.TaskRepository.class }, (proxy, method, args) -> switch (method.getName()) {
                    case "save" -> {
                        saved.add((org.mifos.phee.operator.entity.task.Task) args[0]);
                        yield args[0];
                    }
                    case "existsByWorkflowInstanceKeyAndRecordPosition" -> saved.stream()
                            .anyMatch(t -> t.getWorkflowInstanceKey().equals(args[0]) && t.getRecordPosition().equals(args[1]));
                    default -> throw new UnsupportedOperationException(method.getName());
                }));
        String job = """
                {"valueType":"JOB","position":4321,"intent":"CREATED","timestamp":1796770206000,"value":{"bpmnProcessId":"PayerFundTransfer-greenbank",
                 "processDefinitionKey":2251799813685249,"processInstanceKey":2251799813685250,"type":"payer-block-funds","elementId":"block"}}""";

        setup.importRecord("1-20", job, new ImportProcessor.ImportDetails());
        setup.importRecord("1-20", job, new ImportProcessor.ImportDetails());

        assertEquals(1, saved.size());
        assertEquals(4321L, saved.get(0).getRecordPosition());
    }

    /** PHEE-500 review: the tenant name was one static for every thread, so another thread's tenant leaked in. */
    @Test
    void anotherThreadsTenantNameDoesNotLeakIntoThisOne() throws Exception {
        ThreadLocalContextUtil.setTenantName("greenbank");
        Thread other = new Thread(() -> ThreadLocalContextUtil.setTenantName("redbank"));
        other.start();
        other.join();

        assertEquals("greenbank", ThreadLocalContextUtil.getTenantName());
        ThreadLocalContextUtil.clear();
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    private static void set(Object target, String name, Object value) throws ReflectiveOperationException {
        Field field = StreamsSetup.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private final class RecordingTransactions extends AbstractPlatformTransactionManager {

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            outcomes.add("commit");
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
            outcomes.add("rollback");
            if (rollbackFailure != null) {
                throw rollbackFailure;
            }
        }
    }
}
