package com.aegiscore.aegiscore_resilience_control.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class ContinuousReconciliationJob {

    private static final Logger log = LoggerFactory.getLogger(ContinuousReconciliationJob.class);

    private final JdbcTemplate jdbcTemplate;
    private volatile Map<String, Object> lastAuditResult = Map.of("status", "PENDING_FIRST_RUN");

    public ContinuousReconciliationJob(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Scheduled(fixedRate = 30000)
    public Map<String, Object> verifyZeroSumLedgerInvariant() {
        BigDecimal signedSum = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(signed_amount), 0) FROM ledger_entries",
                BigDecimal.class
        );

        BigDecimal normalizedSum = signedSum != null ? signedSum : BigDecimal.ZERO;
        boolean isBalanced = normalizedSum.compareTo(BigDecimal.ZERO) == 0;
        Instant checkedAt = Instant.now();

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("status", isBalanced ? "HEALTHY_ZERO_SUM" : "CRITICAL_DRIFT_ALERT");
        result.put("signedLedgerSum", normalizedSum);
        result.put("expectedSum", new BigDecimal("0.0000"));
        result.put("checkedAt", checkedAt);

        if (!isBalanced) {
            String alertReason = String.format(
                    "[DRIFT_ALERT] Double-entry invariant violated! SUM(signed_amount) = %s (expected 0.0000). " +
                            "[SUGGESTED_FIX] Run: SELECT tx_id, SUM(signed_amount) FROM ledger_entries GROUP BY tx_id HAVING SUM(signed_amount) <> 0;",
                    normalizedSum
            );

            log.error("🚨 {}", alertReason);

            jdbcTemplate.update(
                    "INSERT INTO rca_incidents (incident_id, tx_id, trace_id, stage, reason, created_at) VALUES (?, ?, ?, ?, ?, NOW())",
                    UUID.randomUUID(),
                    UUID.randomUUID(),
                    "trc-recon-" + checkedAt.toEpochMilli(),
                    "RECON_ZERO_SUM_ALERT",
                    alertReason
            );
        } else {
            log.info("[RECON-30S] Ledger invariant verified: SUM(signed_amount) = {} (BALANCED)", normalizedSum);
        }

        this.lastAuditResult = result;
        return result;
    }

    public Map<String, Object> getLastAuditResult() {
        return lastAuditResult;
    }
}