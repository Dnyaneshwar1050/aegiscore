package com.aegiscore.aegiscore_saga_ledger.domain;

import jakarta.persistence.*;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "rca_incidents")
public class RcaIncidentEntity {

    @Id
    @Column(name = "incident_id")
    private UUID incidentId;

    @Column(name = "tx_id", nullable = false)
    private UUID txId;

    @Column(name = "trace_id", nullable = false)
    private String traceId;

    @Column(name = "stage", nullable = false)
    private String stage;

    @Column(name = "reason", nullable = false)
    private String reason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public RcaIncidentEntity() {}

    public RcaIncidentEntity(UUID incidentId, UUID txId, String traceId, String stage, String reason, Instant createdAt) {
        this.incidentId = incidentId;
        this.txId = txId;
        this.traceId = traceId;
        this.stage = stage;
        this.reason = reason;
        this.createdAt = createdAt;
    }

    public UUID getIncidentId() { return incidentId; }
    public UUID getTxId() { return txId; }
    public String getTraceId() { return traceId; }
    public String getStage() { return stage; }
    public String getReason() { return reason; }
    public Instant getCreatedAt() { return createdAt; }
}