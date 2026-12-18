package com.aegiscore.aegiscore_resilience_control.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

@Service
public class AutonomousRcaService {

    private static final Logger log = LoggerFactory.getLogger(AutonomousRcaService.class);

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public AutonomousRcaService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    public void diagnoseAndPersistDltEvent(String rawPayload,
                                           String headerTraceId,
                                           String exceptionClass,
                                           String exceptionMessage) {
        UUID txId = extractTxIdOrFallback(rawPayload);
        String traceId = resolveTraceId(headerTraceId, rawPayload);
        String safeExClass = exceptionClass != null ? exceptionClass : "UnknownException";
        String safeExMsg = exceptionMessage != null ? exceptionMessage : "No exception message captured";

        String diagnosis;
        String recommendedFix;

        if (safeExMsg.contains("JSON") || safeExClass.contains("Jackson") || safeExMsg.contains("Unrecognized token")) {
            diagnosis = "POISON_PILL_MALFORMED_JSON: Upstream producer published syntactically invalid JSON to aegiscore.tx.commands.";
            recommendedFix = "CONFIG/PRODUCER FIX: Enforce JSON Schema validation at aegiscore-gateway before inserting into outbox_events; purge corrupted payload from DLT.";
        } else if (safeExMsg.contains("MISSING_REQUIRED_FIELD")) {
            diagnosis = "CONTRACT_VIOLATION: Event is missing mandatory fields (txId, sourceAccountId, targetAccountId, or amount).";
            recommendedFix = "CONFIG/CODE FIX: Add @NotNull / @NotBlank bean validation on TransactionRequest DTO in aegiscore-gateway (Port 8081).";
        } else if (safeExMsg.contains("INVALID_AMOUNT")) {
            diagnosis = "NEGATIVE_OR_ZERO_AMOUNT_POISON_PILL: Transaction amount is <= 0 or non-numeric, violating ledger invariants.";
            recommendedFix = "SQL/CODE FIX: Add @DecimalMin(\"0.01\") on gateway ingress and verify no manual inserts into outbox_events bypassed validation.";
        } else if (safeExMsg.contains("SIMULATED_TRANSIENT_OUTAGE")) {
            diagnosis = "EXHAUSTED_RETRIES_DOWNSTREAM_TIMEOUT: Consumer failed all 3 exponential backoff attempts (1s -> 2s -> DLT).";
            recommendedFix = "OPS/SQL FIX: Verify downstream DB/Kafka health, then replay message from aegiscore.tx.commands-dlt after fixing root cause.";
        } else {
            diagnosis = "UNHANDLED_CONSUMER_EXCEPTION (" + safeExClass + "): " + safeExMsg;
            recommendedFix = "SQL/OPS FIX: Inspect traceId=" + traceId + " across event_store and outbox_events; replay DLT offset once patched.";
        }

        String formattedReason = String.format(
                "[DIAGNOSIS] %s | [EXCEPTION] %s: %s | [SUGGESTED_FIX] %s",
                diagnosis, safeExClass, safeExMsg, recommendedFix
        );

        jdbcTemplate.update(
                "INSERT INTO rca_incidents (incident_id, tx_id, trace_id, stage, reason, created_at) VALUES (?, ?, ?, ?, ?, NOW())",
                UUID.randomUUID(), txId, traceId, "DLQ_AUTONOMOUS_RCA", formattedReason
        );

        log.error("[AUTONOMOUS-RCA] Saved DLT diagnosis for txId={} traceId={} -> {}", txId, traceId, formattedReason);
    }

    private UUID extractTxIdOrFallback(String rawPayload) {
        try {
            JsonNode node = objectMapper.readTree(rawPayload);
            if (node.hasNonNull("txId")) {
                return UUID.fromString(node.get("txId").asString());
            }
        } catch (Exception ignored) {
            // Malformed JSON poison pill has no valid UUID; generate synthetic incident txId
        }
        return UUID.randomUUID();
    }

    private String resolveTraceId(String headerTraceId, String rawPayload) {
        if (headerTraceId != null && !headerTraceId.isBlank()) {
            return headerTraceId;
        }
        try {
            JsonNode node = objectMapper.readTree(rawPayload);
            if (node.hasNonNull("traceId")) {
                return node.get("traceId").asString();
            }
        } catch (Exception ignored) {
            // Fallback below
        }
        return "trc-poison-pill-unknown";
    }
}