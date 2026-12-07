# Prepaid Credit Service

Multi-tenant HTTP service (Go 1.22+, PostgreSQL) that tracks prepaid API/cloud credit balances.
Upstream billing services call HMAC-signed endpoints to debit, credit and reverse; tenant clients read
ledger history, daily usage and a reconciliation check. See [DESIGN.md](DESIGN.md) for the design decisions.

## Quick start

Requirements: Go 1.22+, Docker with Compose.

```bash
# 1. PostgreSQL (+ the API container, which applies migrations and seed data on start)
docker compose up -d

# 2. Run the whole test suite (integration tests need the PostgreSQL from step 1)
go test ./...
```

Only the database is needed to run the tests: `docker compose up -d db`.

| Thing | Value |
|---|---|
| API | `http://localhost:8080` (`APP_PORT` to change) |
| PostgreSQL | `localhost:5432`, db `credits`, user/password `credits` (local dev only; `DB_PORT` to change) |
| Signing secret | `SIGNING_SECRET` env var; compose falls back to the spec's example dev secret. **Set your own outside local dev.** |

The integration tests drop and recreate a separate `credits_test` database on every run, so they never touch
the dev data. Point them elsewhere with `TEST_DATABASE_URL`
(default `postgres://credits:credits@localhost:5432/credits?sslmode=disable`).

### Migrations, seed data, reconciliation

Migrations are embedded SQL files in `internal/db/migrations` (schema → row-level security → seed). They are applied
automatically on server start, are idempotent and are guarded by an advisory lock. To run them by hand:

```bash
export DATABASE_URL='postgres://credits:credits@localhost:5432/credits?sslmode=disable'
go run ./cmd/server migrate      # apply migrations + seed
go run ./cmd/server reconcile    # check every account of every tenant; exit code 1 on any drift
SIGNING_SECRET=change-me go run ./cmd/server   # run the API locally
```

Seed data: tenants `tenant_alpha`, `tenant_beta`; accounts `acct_a01` (500.00) and `acct_a02` (1000.00) in alpha,
`acct_b01` (250.00) and `acct_b02` (750.00) in beta. `acct_a01` and `acct_b01` deliberately share the same
handle (`jdoe`) and email.

## API

All requests carry `X-Tenant-ID`. Routes under `/v1/credits/*` additionally need `X-Timestamp` (unix seconds, ±5 min)
and `X-Signature` = lowercase hex `HMAC-SHA256(secret, METHOD\nPATH\nTIMESTAMP\nHEX(SHA256(body)))` (PATH has no query string).

| Method & path | Auth | Notes |
|---|---|---|
| `GET /v1/credits/balance?account_ref=` | signed | 404 unknown account |
| `POST /v1/credits/debit` | signed | `409 insufficient_credits`, idempotent per tenant on `event_id` |
| `POST /v1/credits/credit` | signed | idempotent on `event_id` |
| `POST /v1/credits/reversal` | signed | `404 original_event_not_found`, `409 already_reversed` |
| `GET /v1/accounts/{account_ref}/ledger?limit=&cursor=` | tenant | keyset pagination, newest first |
| `GET /v1/reports/daily-usage?from=&to=` | tenant | UTC days, inclusive |
| `GET /v1/accounts/{account_ref}/reconcile` | tenant | stored balance vs `initial_balance + SUM(delta)` |
| `GET /healthz` | – | |

Errors are `{"error": {"code": "...", "message": "..."}}`. Status codes: `400` invalid input/amount, `401` bad/missing
signature or missing/unknown tenant, `404` unknown account (including another tenant's), `409` conflicts.

Try it with curl:

```bash
TS=$(date +%s); BODY=''; SECRET=test-signing-secret-do-not-use-in-prod
SIG=$(printf 'GET\n/v1/credits/balance\n%s\n%s' "$TS" "$(printf '%s' "$BODY" | sha256sum | cut -d' ' -f1)" \
      | openssl dgst -sha256 -hmac "$SECRET" | awk '{print $2}')
curl -s -H "X-Tenant-ID: tenant_alpha" -H "X-Timestamp: $TS" -H "X-Signature: $SIG" \
     'localhost:8080/v1/credits/balance?account_ref=acct_a01'
```

## Layout

```
cmd/server        entrypoint: serve | migrate | reconcile
internal/api      HTTP handlers, signature + tenant middleware, integration tests
internal/store    all SQL (transactions, locking, RLS tenant binding)
internal/signing  HMAC verification (unit-tested against the spec's example vectors)
internal/money    strict decimal validation (no float64 anywhere)
internal/db       embedded migrations + runner
```

No secrets are committed: the only credentials in the repo are the throwaway local-dev values in
`docker-compose.yml` and the public example secret from the task description.
