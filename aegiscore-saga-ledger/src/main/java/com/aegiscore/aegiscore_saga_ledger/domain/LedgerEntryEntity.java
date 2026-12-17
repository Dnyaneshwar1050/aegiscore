package com.aegiscore.aegiscore_saga_ledger.domain;

import jakarta.persistence.*;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "ledger_entries")
public class LedgerEntryEntity {

    @Id
    @Column(name = "entry_id")
    private UUID entryId;

    @Column(name = "tx_id", nullable = false)
    private UUID txId;

    @Column(name = "trace_id", nullable = false)
    private String traceId;

    @Column(name = "account_id", nullable = false)
    private String accountId;

    @Column(name = "entry_type", nullable = false)
    private String entryType;

    @Column(name = "amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(name = "currency", nullable = false)
    private String currency;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    public LedgerEntryEntity() {}

    public LedgerEntryEntity(UUID entryId, UUID txId, String traceId, String accountId,
                             String entryType, BigDecimal amount, String currency, Instant createdAt) {
        this.entryId = entryId;
        this.txId = txId;
        this.traceId = traceId;
        this.accountId = accountId;
        this.entryType = entryType;
        this.amount = amount;
        this.currency = currency;
        this.createdAt = createdAt;
    }

    public UUID getEntryId() { return entryId; }
    public UUID getTxId() { return txId; }
    public String getTraceId() { return traceId; }
    public String getAccountId() { return accountId; }
    public String getEntryType() { return entryType; }
    public BigDecimal getAmount() { return amount; }
    public String getCurrency() { return currency; }
    public Instant getCreatedAt() { return createdAt; }
}