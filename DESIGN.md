# DESIGN

## 1. Tenant isolation

Two independent layers, so a forgotten filter is not a data leak:

1. **Explicit predicates.** Every query in `internal/store` filters on `tenant_id`; lookups are `(tenant_id, account_ref)`,
   never `account_ref` alone. Another tenant's `account_ref` therefore behaves exactly like a non-existent one (`404`,
   not `403`, so account refs cannot be probed).
2. **PostgreSQL row-level security.** Each request runs in a transaction that does
   `SET LOCAL ROLE app_rls` and `set_config('app.tenant_id', <tenant>, true)`. `app_rls` is not the table owner and has
   no `BYPASSRLS`; the policies on `accounts` and `ledger_entries` are `tenant_id = current_setting('app.tenant_id', true)`
   for both reads and writes (`USING` + `WITH CHECK`). A query that forgets its `WHERE tenant_id` still only sees and
   touches its own tenant, and with no tenant set it sees nothing (fail closed). `TestRowLevelSecurityBlocksUnfilteredQueries`
   proves this by running deliberately unfiltered SQL.

Schema support: handle/email are unique per tenant (not globally); `ledger_entries(account_id, tenant_id)` has a composite
FK to `accounts(id, tenant_id)`, so a ledger row can never reference another tenant's account; the idempotency key is
`UNIQUE (tenant_id, event_id)`. The `app_rls` role has no `UPDATE`/`DELETE` on the ledger, and a trigger makes
`ledger_entries` append-only for everyone.

**Behind a connection pooler.** `SET LOCAL` / `set_config(..., true)` are transaction-scoped and are discarded at
`COMMIT`/`ROLLBACK`, so a pooled connection never carries one request's tenant into the next. This is safe with PgBouncer in
*transaction* pooling mode, where session-level `SET` would leak. The server also uses pgx's unnamed-statement mode
(`QueryExecModeExec`) so it does not depend on server-side prepared statements, which transaction poolers break.
In production, connect as a dedicated non-owner login role (then `SET LOCAL ROLE` is belt and braces) and keep the
migration role separate.

## 2. Locking & concurrency

Every balance mutation is one transaction: `SELECT ... FOR UPDATE` on the account row → idempotency lookup → guarded
`UPDATE accounts SET balance = balance - x WHERE balance >= x` → `INSERT` into `ledger_entries`. The row lock serialises
all writers of one account; the idempotency lookup deliberately happens **after** the lock, so a duplicate that was waiting
sees the committed original and replays it instead of applying twice. The `WHERE balance >= x` guard plus
`CHECK (balance >= 0)` mean an overdraft is impossible even if the lock were removed. Further backstops: the unique
`(tenant_id, event_id)` index (a lost race becomes a retry, not a double charge) and a partial unique index allowing one
reversal per debit. Amounts are `NUMERIC(20,2)` in the database and canonical decimal *strings* in Go; Go never does
arithmetic on them.

**Deadlocks.** Today an operation locks exactly one row, which cannot deadlock. A future endpoint that must lock two
accounts (a transfer) or an account plus a tenant budget row has to take locks in one global order: sort account ids
and lock them in a single `SELECT ... WHERE id = ANY($1) ORDER BY id FOR UPDATE`, and always lock "tenant budget"
*before* accounts (or after, but consistently everywhere). Keep such transactions short, and set `lock_timeout`
so a stuck lock fails fast rather than piling up connections.

## 3. Queries & indexes

Ledger history uses **keyset pagination** on `(created_at DESC, id DESC)` with an opaque cursor holding the last row's
`(created_at µs, id)`. `OFFSET n` makes PostgreSQL read and discard `n` rows (cost grows with page depth on an
ever-growing append-only table) and shifts pages when rows are inserted between requests (duplicates/skips). A keyset
`WHERE (created_at, id) < (c, i)` is an index seek of constant cost and is stable under concurrent inserts.
`created_at` is `clock_timestamp()` taken inside the account lock, so per-account order is monotonic.

| Query | Index |
|---|---|
| Account ledger page | `ledger_account_page_idx (account_id, created_at DESC, id DESC)` |
| Daily usage (per tenant, date range) | `ledger_tenant_day_idx (tenant_id, created_at) INCLUDE (entry_type, delta)`, so it can be an index-only scan |
| Idempotency lookup | `UNIQUE (tenant_id, event_id)` |
| "Already reversed?" | partial unique `(tenant_id, original_event_id) WHERE entry_type = 'reversal'` |

Daily usage buckets by UTC day with a half-open range on `created_at` (sargable; no function on the indexed column).
Reconciliation is a single SQL statement, hence a single snapshot, comparing `accounts.balance` with
`initial_balance + SUM(delta)`.

## 4. Failure modes & trade-offs

- **Reversal arrives before its debit.** The original does not exist yet, so we answer `404 original_event_not_found` and
  record nothing. The caller can retry once the debit is in. We chose this over "parking" the reversal because a parked
  reversal could later be applied against a *different* debit that reuses the id, and the failure is explicit and safe.
  Production would add a short-lived pending-reversal table with a deadline.
- **Commit succeeds, HTTP response is lost.** The client retries with the same `event_id`; the lookup finds the committed
  row and returns the *original* response (the stored `balance_after`), so nothing is charged twice. This is why
  `event_id` is mandatory and why `balance_after` is persisted.
- **Same `event_id`, different payload** (amount, account, type, reference) is `409 idempotency_conflict`.
- **Failed debits are not recorded** (`insufficient_credits` writes nothing), so retrying the same `event_id` later can succeed.
- **Process/DB crash mid-request**: the transaction rolls back as a unit; balance and ledger cannot diverge.
  `reconcile` (endpoint and CLI) exists to catch divergence from anything outside this code path (manual SQL, bugs).

**Left out for the timebox / would change before production**
- Tenant identity comes from `X-Tenant-ID` as the task specifies; in production it must come from authenticated
  credentials (per-tenant keys or mTLS/JWT). Also the shared HMAC secret does not bind the tenant: use per-tenant secrets
  or include the tenant in the signed string, plus replay protection on signatures (nonce store) for the ±5 min window.
- Secret rotation (accept two secrets during a roll), rate limiting, structured access logs/metrics/tracing.
- Table partitioning/archival of old ledger months, a separate read replica for reports, materialised daily rollups.
- Reversal of partial amounts, a pending-reversal queue (above), and a dedicated migration tool (golang-migrate/goose)
  instead of the small embedded runner.
- Seed/migrations assume a superuser or owner role; the FORCE-RLS variant was not used so the owner can seed.
