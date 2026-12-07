CREATE TABLE tenants (
    id         text PRIMARY KEY,
    name       text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE accounts (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id       text NOT NULL REFERENCES tenants (id),
    account_ref     text NOT NULL,
    handle          text NOT NULL,
    email           text NOT NULL,
    initial_balance numeric(20, 2) NOT NULL DEFAULT 0 CHECK (initial_balance >= 0),
    balance         numeric(20, 2) NOT NULL DEFAULT 0 CHECK (balance >= 0),
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- handle/email are unique per tenant, NOT globally.
    CONSTRAINT accounts_tenant_ref_unique    UNIQUE (tenant_id, account_ref),
    CONSTRAINT accounts_tenant_handle_unique UNIQUE (tenant_id, handle),
    CONSTRAINT accounts_tenant_email_unique  UNIQUE (tenant_id, email),
    -- target for the composite FK below: a ledger row can never point at another tenant's account
    CONSTRAINT accounts_id_tenant_unique     UNIQUE (id, tenant_id)
);

CREATE TABLE ledger_entries (
    id                bigserial PRIMARY KEY,
    tenant_id         text NOT NULL,
    account_id        uuid NOT NULL,
    event_id          text NOT NULL,
    entry_type        text NOT NULL CHECK (entry_type IN ('debit', 'credit', 'reversal')),
    delta             numeric(20, 2) NOT NULL,
    balance_after     numeric(20, 2) NOT NULL CHECK (balance_after >= 0),
    reference_id      text NOT NULL,
    original_event_id text,
    created_at        timestamptz NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT ledger_account_fk FOREIGN KEY (account_id, tenant_id) REFERENCES accounts (id, tenant_id),
    -- idempotency key is scoped per tenant
    CONSTRAINT ledger_event_unique UNIQUE (tenant_id, event_id),
    CONSTRAINT ledger_reversal_has_original CHECK ((entry_type = 'reversal') = (original_event_id IS NOT NULL)),
    CONSTRAINT ledger_delta_sign CHECK (
        (entry_type = 'debit' AND delta < 0) OR (entry_type <> 'debit' AND delta > 0))
);

-- A debit can be reversed at most once, enforced by the database (backstop for the app-level check).
CREATE UNIQUE INDEX ledger_one_reversal_per_debit
    ON ledger_entries (tenant_id, original_event_id) WHERE entry_type = 'reversal';

-- Keyset pagination of one account's history: (created_at DESC, id DESC).
CREATE INDEX ledger_account_page_idx ON ledger_entries (account_id, created_at DESC, id DESC);

-- Daily usage: range scan per tenant, index-only for the aggregated columns.
CREATE INDEX ledger_tenant_day_idx ON ledger_entries (tenant_id, created_at) INCLUDE (entry_type, delta);

-- Append-only, even for superusers/owners (the app role also has no UPDATE/DELETE privilege).
CREATE FUNCTION ledger_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only';
END
$$;

CREATE TRIGGER ledger_no_update_delete
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_append_only();
