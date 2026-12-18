package com.aegiscore.aegiscore_resilience_control.controller;

import com.aegiscore.aegiscore_resilience_control.service.ContinuousReconciliationJob;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/v1/resilience")
@CrossOrigin(origins = "*")
public class ResilienceController {

    private final ContinuousReconciliationJob reconciliationJob;
    private final JdbcTemplate jdbcTemplate;

    public ResilienceController(ContinuousReconciliationJob reconciliationJob,
                                JdbcTemplate jdbcTemplate) {
        this.reconciliationJob = reconciliationJob;
        this.jdbcTemplate = jdbcTemplate;
    }

    @GetMapping("/reconcile/status")
    public Map<String, Object> getLatestReconciliationStatus() {
        return reconciliationJob.getLastAuditResult();
    }

    @PostMapping("/reconcile/run-now")
    public Map<String, Object> runReconciliationNow() {
        return reconciliationJob.verifyZeroSumLedgerInvariant();
    }

    @GetMapping("/rca-incidents")
    public Object getAllRcaIncidents() {
        return jdbcTemplate.queryForList(
                "SELECT incident_id, tx_id, trace_id, stage, reason, created_at FROM rca_incidents ORDER BY created_at DESC LIMIT 25"
        );
    }
}