package org.mifos.phee.operator.streams;

import java.util.Map;
import org.mifos.phee.operator.entity.tenant.ThreadLocalContextUtil;
import org.mifos.phee.operator.tenants.TenantsService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Tries again to record the paying bank's outcomes from a file that couldn't be read when it was named (PHEE-486): every
 * 30 seconds, as the workflow's tenant, for up to two hours. Kept in memory: an importer restart in that time loses the
 * retry, and the rows are then recorded when the workflow next lists them.
 */
@Component
public class OutcomeFileRetry {

    static final int MAX_ATTEMPTS = 240;

    private static final Logger logger = LoggerFactory.getLogger(OutcomeFileRetry.class);

    private final InflightBatchManager inflightBatchManager;
    private final TenantsService tenantsService;
    private final TransactionTemplate transactionTemplate;

    public OutcomeFileRetry(InflightBatchManager inflightBatchManager, TenantsService tenantsService, TransactionTemplate transactionTemplate) {
        this.inflightBatchManager = inflightBatchManager;
        this.tenantsService = tenantsService;
        this.transactionTemplate = transactionTemplate;
    }

    @Scheduled(fixedDelay = 30_000, initialDelay = 30_000)
    public void retryPendingOutcomes() {
        for (Map.Entry<Long, InflightBatchManager.PendingOutcomes> entry : inflightBatchManager.pendingOutcomes().entrySet()) {
            Long workflowInstanceKey = entry.getKey();
            InflightBatchManager.PendingOutcomes pending = entry.getValue();
            if (pending.attempts() >= MAX_ATTEMPTS) {
                logger.error("Batch workflow {}: the paying bank's outcomes ({}) couldn't be read in {} tries; its rows stay ongoing",
                        workflowInstanceKey, pending.file(), pending.attempts());
                inflightBatchManager.abandonPendingOutcomes(workflowInstanceKey);
                continue;
            }
            try {
                ThreadLocalContextUtil.setTenant(tenantsService.getTenantDataSource(pending.tenant()));
                ThreadLocalContextUtil.setTenantName(pending.tenant());
                transactionTemplate.executeWithoutResult(
                        status -> inflightBatchManager.recordClosedLoopOutcomesFile(workflowInstanceKey, pending.file(), pending.timestamp()));
            } catch (RuntimeException e) {
                logger.warn("Batch workflow {}: retrying the paying bank's outcomes failed: {}", workflowInstanceKey, e.toString());
            } finally {
                ThreadLocalContextUtil.clear();
            }
        }
    }
}
