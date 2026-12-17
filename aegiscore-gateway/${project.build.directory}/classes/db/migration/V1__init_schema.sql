-- 1. Accounts (Read model for current balance)
CREATE TABLE accounts (
                          account_id VARCHAR(64) PRIMARY KEY,
                          balance NUMERIC(19, 4) NOT NULL DEFAULT 0.0000,
                          currency CHAR(3) NOT NULL DEFAULT 'INR'
);

-- 2. Event Store (Append-only immutable history)
CREATE TABLE event_store (
                             event_id UUID PRIMARY KEY,
                             aggregate_id VARCHAR(64) NOT NULL,
                             event_type VARCHAR(100) NOT NULL,
                             payload JSONB NOT NULL,
                             created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_event_store_aggregate ON event_store (aggregate_id, created_at);

-- 3. Outbox Events (Reliable Kafka publishing)
CREATE TABLE outbox_events (
                               event_id UUID PRIMARY KEY,
                               partition_key VARCHAR(64) NOT NULL,
                               payload JSONB NOT NULL,
                               published BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX idx_outbox_unpublished ON outbox_events (published) WHERE published = FALSE;

-- 4. Ledger Entries (Double-entry accounting)
CREATE TABLE ledger_entries (
                                entry_id UUID PRIMARY KEY,
                                tx_id UUID NOT NULL,
                                account_id VARCHAR(64) NOT NULL REFERENCES accounts(account_id),
                                entry_type VARCHAR(10) NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT')),
                                signed_amount NUMERIC(19, 4) NOT NULL
);

CREATE INDEX idx_ledger_tx_id ON ledger_entries (tx_id);

-- 5. RCA Incidents (Failure diagnostics)
CREATE TABLE rca_incidents (
                               incident_id UUID PRIMARY KEY,
                               trace_id VARCHAR(64) NOT NULL,
                               error_type VARCHAR(100) NOT NULL,
                               diagnosis TEXT NOT NULL,
                               suggested_fix TEXT
);