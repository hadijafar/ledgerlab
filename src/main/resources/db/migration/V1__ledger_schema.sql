CREATE TABLE app_user (id UUID PRIMARY KEY, display_name TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE account (
 id UUID PRIMARY KEY, owner_id UUID NOT NULL REFERENCES app_user(id), name TEXT NOT NULL,
 currency CHAR(3) NOT NULL CHECK (currency = 'CAD'), status TEXT NOT NULL CHECK (status IN ('OPEN','CLOSED')),
 balance_minor BIGINT NOT NULL DEFAULT 0 CHECK (balance_minor >= 0), created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE transfer (
 id UUID PRIMARY KEY, source_account_id UUID NOT NULL REFERENCES account(id), destination_account_id UUID NOT NULL REFERENCES account(id),
 amount_minor BIGINT NOT NULL CHECK (amount_minor > 0), currency CHAR(3) NOT NULL CHECK (currency = 'CAD'),
 status TEXT NOT NULL CHECK (status IN ('POSTED','REVERSED')), reversal_of_transfer_id UUID UNIQUE REFERENCES transfer(id),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), CHECK (source_account_id <> destination_account_id)
);
CREATE TABLE journal_transaction (
 id UUID PRIMARY KEY, transfer_id UUID NOT NULL UNIQUE REFERENCES transfer(id), transaction_type TEXT NOT NULL CHECK (transaction_type IN ('TRANSFER','REVERSAL')),
 reversal_of_id UUID UNIQUE REFERENCES journal_transaction(id), created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE journal_entry (
 id UUID PRIMARY KEY, journal_transaction_id UUID NOT NULL REFERENCES journal_transaction(id), account_id UUID NOT NULL REFERENCES account(id),
 entry_side TEXT NOT NULL CHECK (entry_side IN ('DEBIT','CREDIT')), amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
 currency CHAR(3) NOT NULL CHECK (currency = 'CAD'), created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX journal_entry_account_idx ON journal_entry(account_id, created_at);
CREATE TABLE idempotency_record (
 scope UUID NOT NULL, idempotency_key TEXT NOT NULL, request_fingerprint TEXT NOT NULL, transfer_id UUID REFERENCES transfer(id),
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY(scope, idempotency_key), CHECK (length(idempotency_key) BETWEEN 1 AND 128)
);
CREATE TABLE outbox_event (
 id UUID PRIMARY KEY, event_type TEXT NOT NULL, aggregate_id UUID NOT NULL, payload JSONB NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ, attempt_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE reconciliation_run (
 id UUID PRIMARY KEY, account_id UUID NOT NULL REFERENCES account(id), status TEXT NOT NULL,
 expected_balance_minor BIGINT NOT NULL, actual_balance_minor BIGINT NOT NULL, difference_minor BIGINT NOT NULL,
 started_at TIMESTAMPTZ NOT NULL DEFAULT now(), completed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO app_user(id, display_name) VALUES ('00000000-0000-0000-0000-000000000001', 'Demo User');
INSERT INTO account(id, owner_id, name, currency, status, balance_minor) VALUES
('10000000-0000-0000-0000-000000000001','00000000-0000-0000-0000-000000000001','Everyday Account','CAD','OPEN',250000),
('10000000-0000-0000-0000-000000000002','00000000-0000-0000-0000-000000000001','Savings Account','CAD','OPEN',125000);
