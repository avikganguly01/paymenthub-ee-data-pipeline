package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import com.jayway.jsonpath.DocumentContext;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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

    @BeforeEach
    void setUp() throws ReflectiveOperationException {
        setup = new StreamsSetup();
        set(setup, "tenantsService", new TenantsService() {

            @Override
            public DataSource getTenantDataSource(String tenantIdentifier) {
                tenantsSeen.add(tenantIdentifier);
                return TENANT;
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
        setup.process("1-10", VARIABLE_RECORD);

        assertEquals(List.of("commit"), outcomes);
        assertEquals(List.of("greenbank"), tenantsSeen);
        assertNull(ThreadLocalContextUtil.getTenant());
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    @Test
    void aRecordThatFailsPartWayIsRolledBackNotCommittedAndTheTenantIsCleared() {
        variableFailure = new IllegalStateException("transfer saved, then the variable failed");

        assertDoesNotThrow(() -> setup.process("1-11", VARIABLE_RECORD));

        assertEquals(List.of("rollback"), outcomes);
        assertNull(ThreadLocalContextUtil.getTenant());
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    @Test
    void aRecordThatIsntJsonIsSkippedAndDoesntStopTheStream() {
        assertDoesNotThrow(() -> setup.process("1-12", "not json {"));

        assertEquals(List.of(), outcomes);
        assertNull(ThreadLocalContextUtil.getTenant());
        assertNull(ThreadLocalContextUtil.getTenantName());
    }

    @Test
    void aNullRecordIsSkipped() {
        assertDoesNotThrow(() -> setup.process("1-13", null));

        assertEquals(List.of(), outcomes);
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
        }
    }
}
