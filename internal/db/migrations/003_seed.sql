INSERT INTO tenants (id, name) VALUES
    ('tenant_alpha', 'Alpha Corp'),
    ('tenant_beta',  'Beta Inc')
ON CONFLICT DO NOTHING;

-- 'jdoe' / jdoe@example.com exists in BOTH tenants on purpose: handles/emails are per-tenant unique.
INSERT INTO accounts (tenant_id, account_ref, handle, email, initial_balance, balance) VALUES
    ('tenant_alpha', 'acct_a01', 'jdoe',   'jdoe@example.com',   500.00,  500.00),
    ('tenant_alpha', 'acct_a02', 'asmith', 'asmith@example.com', 1000.00, 1000.00),
    ('tenant_beta',  'acct_b01', 'jdoe',   'jdoe@example.com',   250.00,  250.00),
    ('tenant_beta',  'acct_b02', 'bwayne', 'bwayne@example.com', 750.00,  750.00)
ON CONFLICT DO NOTHING;
