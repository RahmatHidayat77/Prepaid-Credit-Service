package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/api"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/db"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/signing"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/store"
)

const (
	secret      = "test-signing-secret-do-not-use-in-prod"
	testDBName  = "credits_test"
	defaultDSN  = "postgres://credits:credits@localhost:5432/credits?sslmode=disable"
	fixedUnixTS = 1767225600 // timestamp used by the spec's example signatures
)

var (
	pool    *pgxpool.Pool // superuser pool: seeds fixtures, inspects/tampers data directly
	st      *store.Store
	srv     *httptest.Server // real clock
	fixedSv *httptest.Server // clock frozen at the spec's example timestamp
	seq     atomic.Int64
)

func TestMain(m *testing.M) { os.Exit(run(m)) }

func run(m *testing.M) int {
	ctx := context.Background()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		dsn = defaultDSN
	}

	// Recreate a dedicated database so tests never touch dev data and always start from the seed.
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cannot reach PostgreSQL (%v)\nstart it with: docker compose up -d db   (or set TEST_DATABASE_URL)\n", err)
		return 1
	}
	for _, q := range []string{
		`DROP DATABASE IF EXISTS ` + testDBName + ` WITH (FORCE)`,
		`CREATE DATABASE ` + testDBName,
	} {
		if _, err := admin.Exec(ctx, q); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	admin.Close(ctx)

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	cfg.ConnConfig.Database = testDBName
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec // same mode as production binary
	cfg.MaxConns = 40
	pool, err = pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		return 1
	}

	st = store.New(pool)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv = httptest.NewServer(api.New(st, api.Config{Secret: []byte(secret)}, quiet))
	defer srv.Close()
	fixedSv = httptest.NewServer(api.New(st, api.Config{
		Secret: []byte(secret),
		Now:    func() time.Time { return time.Unix(fixedUnixTS, 0) },
	}, quiet))
	defer fixedSv.Close()
	return m.Run()
}

// ---- fixtures ----------------------------------------------------------------------------

func uniq(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano()%1e9, seq.Add(1))
}

// newAccount inserts an account (as superuser) and returns its account_ref.
func newAccount(t *testing.T, tenant, balance string) string {
	t.Helper()
	ref := uniq("acct")
	_, err := pool.Exec(context.Background(), `
		INSERT INTO accounts (tenant_id, account_ref, handle, email, initial_balance, balance)
		VALUES ($1, $2, $2, $2 || '@example.com', $3::numeric, $3::numeric)`, tenant, ref, balance)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func newTenant(t *testing.T) string {
	t.Helper()
	id := uniq("tenant")
	if _, err := pool.Exec(context.Background(), `INSERT INTO tenants (id, name) VALUES ($1, $1)`, id); err != nil {
		t.Fatal(err)
	}
	return id
}

// ---- HTTP helpers ------------------------------------------------------------------------

type opts struct {
	tenant  string // X-Tenant-ID (omitted when empty)
	noSign  bool
	ts      int64  // 0 => server clock
	sig     string // override signature
	rawBody string // send exactly this body (overrides the marshalled payload)
}

func do(t *testing.T, s *httptest.Server, method, pathQuery string, payload any, o opts) (int, map[string]any) {
	t.Helper()
	var body []byte
	switch {
	case o.rawBody != "":
		body = []byte(o.rawBody)
	case payload != nil:
		body, _ = json.Marshal(payload)
	}
	u, _ := url.Parse(pathQuery)
	req, _ := http.NewRequest(method, s.URL+pathQuery, bytes.NewReader(body))
	if o.tenant != "" {
		req.Header.Set("X-Tenant-ID", o.tenant)
	}
	if !o.noSign {
		ts := o.ts
		if ts == 0 {
			ts = time.Now().Unix()
		}
		tss := strconv.FormatInt(ts, 10)
		sig := o.sig
		if sig == "" {
			sig = signing.Sign([]byte(secret), method, u.Path, tss, body)
		}
		req.Header.Set("X-Timestamp", tss)
		req.Header.Set("X-Signature", sig)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out
}

func post(t *testing.T, tenant, path string, payload any) (int, map[string]any) {
	return do(t, srv, "POST", path, payload, opts{tenant: tenant})
}

func get(t *testing.T, tenant, pathQuery string) (int, map[string]any) {
	return do(t, srv, "GET", pathQuery, nil, opts{tenant: tenant})
}

type m = map[string]string

func debit(t *testing.T, tenant, ref, event, amount string) (int, map[string]any) {
	return post(t, tenant, "/v1/credits/debit", m{"event_id": event, "reference_id": "ref-" + event, "account_ref": ref, "amount": amount})
}

func credit(t *testing.T, tenant, ref, event, amount string) (int, map[string]any) {
	return post(t, tenant, "/v1/credits/credit", m{"event_id": event, "reference_id": "ref-" + event, "account_ref": ref, "amount": amount})
}

func reverse(t *testing.T, tenant, ref, event, original, amount string) (int, map[string]any) {
	return post(t, tenant, "/v1/credits/reversal", m{"event_id": event, "original_event_id": original, "account_ref": ref, "amount": amount})
}

func errCode(body map[string]any) string {
	if e, ok := body["error"].(map[string]any); ok {
		s, _ := e["code"].(string)
		return s
	}
	return ""
}

func dbBalance(t *testing.T, tenant, ref string) string {
	t.Helper()
	var b string
	if err := pool.QueryRow(context.Background(),
		`SELECT balance::text FROM accounts WHERE tenant_id=$1 AND account_ref=$2`, tenant, ref).Scan(&b); err != nil {
		t.Fatal(err)
	}
	return b
}

func ledgerCount(t *testing.T, tenant, ref string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `
		SELECT count(*) FROM ledger_entries l JOIN accounts a ON a.id = l.account_id
		WHERE a.tenant_id=$1 AND a.account_ref=$2`, tenant, ref).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func mustEq(t *testing.T, what string, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

func jsonBytes(v any) ([]byte, error) { return json.Marshal(v) }

func signFor(method, path string, ts int64, body []byte) string {
	return signing.Sign([]byte(secret), method, path, strconv.FormatInt(ts, 10), body)
}

// j joins its arguments with single spaces (fmt.Sprint omits the space between two strings).
func j(a ...any) string {
	parts := make([]string, len(a))
	for i, v := range a {
		parts[i] = fmt.Sprint(v)
	}
	return strings.Join(parts, " ")
}
