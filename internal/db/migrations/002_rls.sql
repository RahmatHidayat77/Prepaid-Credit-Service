-- Defence in depth for tenant isolation. Every request transaction runs
--   SET LOCAL ROLE app_rls;  SELECT set_config('app.tenant_id', <tenant>, true);
-- so PostgreSQL itself filters rows even if a query forgets its tenant_id predicate.
-- Both settings are transaction-local, so they are safe behind a transaction-mode pooler.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'app_rls') THEN
        CREATE ROLE app_rls NOLOGIN;
    END IF;
END
$$;

GRANT app_rls TO CURRENT_USER;

GRANT USAGE ON SCHEMA public TO app_rls;
GRANT SELECT ON tenants TO app_rls;
GRANT SELECT, UPDATE (balance) ON accounts TO app_rls;
GRANT SELECT, INSERT ON ledger_entries TO app_rls; -- no UPDATE/DELETE: append-only
GRANT USAGE ON SEQUENCE ledger_entries_id_seq TO app_rls;

ALTER TABLE accounts       ENABLE ROW LEVEL SECURITY;
ALTER TABLE ledger_entries ENABLE ROW LEVEL SECURITY;

-- current_setting(..., true) is NULL/'' when no tenant is set => no rows match (fail closed).
CREATE POLICY accounts_tenant_isolation ON accounts
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

CREATE POLICY ledger_tenant_isolation ON ledger_entries
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
