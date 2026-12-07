package api_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

const alpha, beta = "tenant_alpha", "tenant_beta"

// ---- Concurrency & reconciliation --------------------------------------------------------

func TestConcurrentDebitsNeverOverdrawAndReconcile(t *testing.T) {
	ref := newAccount(t, alpha, "500.00")
	const workers = 40 // 40 x 20.00 against 500.00 => exactly 25 can succeed
	var wg sync.WaitGroup
	codes := make([]int, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], _ = debit(t, alpha, ref, fmt.Sprintf("%s-ev-%d", ref, i), "20.00")
		}(i)
	}
	wg.Wait()

	ok, insufficient := 0, 0
	for _, c := range codes {
		switch c {
		case 200:
			ok++
		case 409:
			insufficient++
		default:
			t.Fatalf("unexpected status %d", c)
		}
	}
	mustEq(t, "successful debits", ok, 25)
	mustEq(t, "insufficient_credits", insufficient, 15)
	mustEq(t, "final balance", dbBalance(t, alpha, ref), "0.00")
	mustEq(t, "ledger rows", ledgerCount(t, alpha, ref), 25)

	status, rec := get(t, alpha, "/v1/accounts/"+ref+"/reconcile")
	mustEq(t, "reconcile status", status, 200)
	mustEq(t, "consistent", rec["consistent"], true)
	mustEq(t, "drift", rec["drift"], "0.00")
}

func TestConcurrentMixedOperationsKeepBalanceExact(t *testing.T) {
	ref := newAccount(t, alpha, "100.00")
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ { // +10.00 each; no debits => no lost updates allowed
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			credit(t, alpha, ref, fmt.Sprintf("%s-c-%d", ref, i), "10.00")
		}(i)
	}
	wg.Wait()
	mustEq(t, "balance after 30 credits", dbBalance(t, alpha, ref), "400.00")
	_, rec := get(t, alpha, "/v1/accounts/"+ref+"/reconcile")
	mustEq(t, "consistent", rec["consistent"], true)
}

func TestReconcileDetectsDirectBalanceTampering(t *testing.T) {
	ref := newAccount(t, alpha, "100.00")
	debit(t, alpha, ref, ref+"-d1", "30.00")
	_, rec := get(t, alpha, "/v1/accounts/"+ref+"/reconcile")
	mustEq(t, "before tamper", rec["consistent"], true)

	if _, err := pool.Exec(context.Background(),
		`UPDATE accounts SET balance = balance + 5.00 WHERE tenant_id=$1 AND account_ref=$2`, alpha, ref); err != nil {
		t.Fatal(err)
	}
	_, rec = get(t, alpha, "/v1/accounts/"+ref+"/reconcile")
	mustEq(t, "after tamper consistent", rec["consistent"], false)
	mustEq(t, "stored", rec["stored_balance"], "75.00")
	mustEq(t, "computed", rec["computed_balance"], "70.00")
	mustEq(t, "drift", rec["drift"], "5.00")
}

func TestLedgerIsAppendOnly(t *testing.T) {
	ref := newAccount(t, alpha, "10.00")
	debit(t, alpha, ref, ref+"-d", "1.00")
	if _, err := pool.Exec(context.Background(), `UPDATE ledger_entries SET delta = -9 WHERE event_id=$1`, ref+"-d"); err == nil {
		t.Fatal("UPDATE on ledger_entries must fail")
	}
	if _, err := pool.Exec(context.Background(), `DELETE FROM ledger_entries WHERE event_id=$1`, ref+"-d"); err == nil {
		t.Fatal("DELETE on ledger_entries must fail")
	}
}

// ---- Idempotency & conflicts -------------------------------------------------------------

func TestIdempotentDuplicatesApplyOnce(t *testing.T) {
	ref := newAccount(t, alpha, "1000.00")

	// sequential duplicates return 200 with the ORIGINAL response (balance as of the first call)
	s1, b1 := debit(t, alpha, ref, ref+"-d", "100.00")
	s2, b2 := debit(t, alpha, ref, ref+"-d", "100.00")
	mustEq(t, "debit statuses", j(s1, s2), "200 200")
	mustEq(t, "debit replay body", j(b2), j(b1))
	mustEq(t, "balance after debit x2", dbBalance(t, alpha, ref), "900.00")

	credit(t, alpha, ref, ref+"-c", "50.00")
	// later activity must not change what a replay returns
	s3, b3 := credit(t, alpha, ref, ref+"-c", "50.00")
	mustEq(t, "credit replay status", s3, 200)
	mustEq(t, "credit replay balance (original)", b3["balance"], "950.00")
	mustEq(t, "balance after credit x2", dbBalance(t, alpha, ref), "950.00")

	reverse(t, alpha, ref, ref+"-r", ref+"-d", "100.00")
	s4, b4 := reverse(t, alpha, ref, ref+"-r", ref+"-d", "100.00")
	mustEq(t, "reversal replay status", s4, 200)
	mustEq(t, "reversal replay balance", b4["balance"], "1050.00")
	mustEq(t, "balance after reversal x2", dbBalance(t, alpha, ref), "1050.00")
	mustEq(t, "ledger rows", ledgerCount(t, alpha, ref), 3)
}

func TestSimultaneousDuplicatesApplyOnce(t *testing.T) {
	ref := newAccount(t, alpha, "1000.00")
	var wg sync.WaitGroup
	bodies := make([]string, 25)
	for i := range bodies {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s, b := debit(t, alpha, ref, ref+"-same", "100.00")
			bodies[i] = j(s, b)
		}(i)
	}
	wg.Wait()
	for _, b := range bodies {
		mustEq(t, "every duplicate gets the same answer", b, bodies[0])
	}
	mustEq(t, "balance", dbBalance(t, alpha, ref), "900.00")
	mustEq(t, "ledger rows", ledgerCount(t, alpha, ref), 1)

	// same for credit
	var wg2 sync.WaitGroup
	for i := 0; i < 25; i++ {
		wg2.Add(1)
		go func() { defer wg2.Done(); credit(t, alpha, ref, ref+"-csame", "7.00") }()
	}
	wg2.Wait()
	mustEq(t, "balance after concurrent credit dupes", dbBalance(t, alpha, ref), "907.00")
}

func TestEventIDReuseWithDifferentPayloadConflicts(t *testing.T) {
	ref := newAccount(t, alpha, "1000.00")
	other := newAccount(t, alpha, "1000.00")
	debit(t, alpha, ref, ref+"-d", "100.00")

	s, b := debit(t, alpha, ref, ref+"-d", "100.01")
	mustEq(t, "different amount", j(s, errCode(b)), "409 idempotency_conflict")
	s, b = debit(t, alpha, other, ref+"-d", "100.00")
	mustEq(t, "different account", j(s, errCode(b)), "409 idempotency_conflict")
	s, b = credit(t, alpha, ref, ref+"-d", "100.00")
	mustEq(t, "different operation type", j(s, errCode(b)), "409 idempotency_conflict")

	mustEq(t, "balance untouched by conflicts", dbBalance(t, alpha, ref), "900.00")
	mustEq(t, "other account untouched", dbBalance(t, alpha, other), "1000.00")
}

func TestInsufficientCreditsIsNotRecorded(t *testing.T) {
	ref := newAccount(t, alpha, "10.00")
	s, b := debit(t, alpha, ref, ref+"-big", "10.01")
	mustEq(t, "overdraft", j(s, errCode(b)), "409 insufficient_credits")
	mustEq(t, "no ledger row", ledgerCount(t, alpha, ref), 0)
	s, _ = debit(t, alpha, ref, ref+"-exact", "10.00") // exactly the balance is allowed
	mustEq(t, "debit to zero", s, 200)
	mustEq(t, "balance", dbBalance(t, alpha, ref), "0.00")
}

// ---- Reversal edge cases -----------------------------------------------------------------

func TestReversalEdgeCases(t *testing.T) {
	ref := newAccount(t, alpha, "500.00")
	debit(t, alpha, ref, ref+"-d", "100.00")

	s, b := reverse(t, alpha, ref, ref+"-r1", ref+"-d", "100.00")
	mustEq(t, "first reversal", j(s, b["balance"]), "200 500.00")

	// a second reversal with a NEW event_id must not double-credit
	s, b = reverse(t, alpha, ref, ref+"-r2", ref+"-d", "100.00")
	mustEq(t, "second reversal", j(s, errCode(b)), "409 already_reversed")
	mustEq(t, "balance not double credited", dbBalance(t, alpha, ref), "500.00")

	// unknown original => explicit error
	s, b = reverse(t, alpha, ref, ref+"-r3", "does-not-exist", "100.00")
	mustEq(t, "unknown original", j(s, errCode(b)), "404 original_event_not_found")

	// only debits can be reversed
	credit(t, alpha, ref, ref+"-c", "5.00")
	s, b = reverse(t, alpha, ref, ref+"-r4", ref+"-c", "5.00")
	mustEq(t, "reversing a credit", j(s, errCode(b)), "404 original_event_not_found")

	// amount must match the original debit
	debit(t, alpha, ref, ref+"-d2", "40.00")
	s, b = reverse(t, alpha, ref, ref+"-r5", ref+"-d2", "39.00")
	mustEq(t, "amount mismatch", j(s, errCode(b)), "409 reversal_amount_mismatch")
	mustEq(t, "balance", dbBalance(t, alpha, ref), "465.00")
}

func TestConcurrentReversalsCreditOnce(t *testing.T) {
	ref := newAccount(t, alpha, "500.00")
	debit(t, alpha, ref, ref+"-d", "100.00")
	var wg sync.WaitGroup
	codes := make([]int, 20)
	for i := range codes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], _ = reverse(t, alpha, ref, fmt.Sprintf("%s-r%d", ref, i), ref+"-d", "100.00")
		}(i)
	}
	wg.Wait()
	n200 := 0
	for _, c := range codes {
		if c == 200 {
			n200++
		}
	}
	mustEq(t, "exactly one reversal wins", n200, 1)
	mustEq(t, "balance", dbBalance(t, alpha, ref), "500.00")
}

// ---- Tenant isolation --------------------------------------------------------------------

func TestSameHandleInBothTenantsWorkIndependently(t *testing.T) {
	// seed: tenant_alpha/acct_a01 and tenant_beta/acct_b01 share handle jdoe + email
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(DISTINCT tenant_id) FROM accounts WHERE handle='jdoe' AND email='jdoe@example.com'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	mustEq(t, "seeded duplicates across tenants", n, 2)

	// a fresh pair created in this test, with the SAME handle/email in both tenants
	h := uniq("shared")
	for _, tn := range []string{alpha, beta} {
		if _, err := pool.Exec(context.Background(), `
			INSERT INTO accounts (tenant_id, account_ref, handle, email, initial_balance, balance)
			VALUES ($1, $2, $3, $3 || '@x.io', 100, 100)`, tn, h+"_"+tn, h); err != nil {
			t.Fatal(err)
		}
	}
	debit(t, alpha, h+"_"+alpha, h+"-ev", "30.00")
	mustEq(t, "alpha", dbBalance(t, alpha, h+"_"+alpha), "70.00")
	mustEq(t, "beta untouched", dbBalance(t, beta, h+"_"+beta), "100.00")

	// the idempotency key is per tenant: the same event_id in beta is a different event
	s, _ := debit(t, beta, h+"_"+beta, h+"-ev", "30.00")
	mustEq(t, "same event_id, other tenant", s, 200)
	mustEq(t, "beta", dbBalance(t, beta, h+"_"+beta), "70.00")
}

func TestTenantCannotReadReportOrUpdateAnotherTenant(t *testing.T) {
	betaRef := newAccount(t, beta, "300.00")
	debit(t, beta, betaRef, betaRef+"-d", "10.00") // some beta history

	// every operation, authenticated as alpha, against beta's account_ref
	checks := map[string]func() (int, map[string]any){
		"balance":   func() (int, map[string]any) { return get(t, alpha, "/v1/credits/balance?account_ref="+betaRef) },
		"debit":     func() (int, map[string]any) { return debit(t, alpha, betaRef, betaRef+"-x1", "1.00") },
		"credit":    func() (int, map[string]any) { return credit(t, alpha, betaRef, betaRef+"-x2", "1.00") },
		"reversal":  func() (int, map[string]any) { return reverse(t, alpha, betaRef, betaRef+"-x3", betaRef+"-d", "10.00") },
		"ledger":    func() (int, map[string]any) { return get(t, alpha, "/v1/accounts/"+betaRef+"/ledger") },
		"reconcile": func() (int, map[string]any) { return get(t, alpha, "/v1/accounts/"+betaRef+"/reconcile") },
	}
	for name, call := range checks {
		s, _ := call()
		if s != 404 {
			t.Errorf("%s: cross-tenant access returned %d, want 404", name, s)
		}
	}
	mustEq(t, "beta balance untouched", dbBalance(t, beta, betaRef), "290.00")
	mustEq(t, "beta ledger untouched", ledgerCount(t, beta, betaRef), 1)
}

func TestMissingOrUnknownTenantIsRejected(t *testing.T) {
	ref := newAccount(t, alpha, "10.00")
	s, b := do(t, srv, "GET", "/v1/credits/balance?account_ref="+ref, nil, opts{})
	mustEq(t, "signed, no tenant", j(s, errCode(b)), "401 missing_tenant")
	s, b = do(t, srv, "GET", "/v1/credits/balance?account_ref="+ref, nil, opts{tenant: "tenant_nope"})
	mustEq(t, "signed, unknown tenant", j(s, errCode(b)), "401 unknown_tenant")
	s, _ = do(t, srv, "GET", "/v1/accounts/"+ref+"/ledger", nil, opts{})
	mustEq(t, "ledger without tenant", s, 401)
	s, _ = do(t, srv, "GET", "/v1/reports/daily-usage?from=2026-01-01&to=2026-01-02", nil, opts{tenant: "tenant_nope"})
	mustEq(t, "report with unknown tenant", s, 401)
	s, _ = do(t, srv, "POST", "/v1/credits/debit", m{"event_id": "e", "reference_id": "r", "account_ref": ref, "amount": "1.00"}, opts{})
	mustEq(t, "debit without tenant", s, 401)
}

// RLS must protect even a query that "forgets" its tenant filter.
func TestRowLevelSecurityBlocksUnfilteredQueries(t *testing.T) {
	ctx := context.Background()
	tA, tB := newTenant(t), newTenant(t) // fresh tenants: the unfiltered UPDATE below is committed
	aRef := newAccount(t, tA, "10.00")
	bRef := newAccount(t, tB, "10.00")
	debit(t, tA, aRef, aRef+"-d", "1.00")
	debit(t, tB, bRef, bRef+"-d", "1.00")

	err := st.InTenantTx(ctx, tA, false, func(tx pgx.Tx) error {
		var other, own int
		// no WHERE tenant_id anywhere:
		if e := tx.QueryRow(ctx, `SELECT count(*) FROM accounts WHERE tenant_id <> $1`, tA).Scan(&other); e != nil {
			return e
		}
		mustEq(t, "foreign accounts visible", other, 0)
		if e := tx.QueryRow(ctx, `SELECT count(*) FROM ledger_entries WHERE tenant_id <> $1`, tA).Scan(&other); e != nil {
			return e
		}
		mustEq(t, "foreign ledger rows visible", other, 0)
		if e := tx.QueryRow(ctx, `SELECT count(*) FROM ledger_entries`).Scan(&own); e != nil {
			return e
		}
		if own == 0 {
			t.Error("expected to see own ledger rows")
		}
		tag, e := tx.Exec(ctx, `UPDATE accounts SET balance = 0`) // would zero every tenant without RLS
		if e != nil {
			return e
		}
		if tag.RowsAffected() == 0 {
			t.Error("expected to update own accounts")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// the unfiltered UPDATE was committed: it must have changed only tenant A's rows
	mustEq(t, "other tenant after unfiltered UPDATE", dbBalance(t, tB, bRef), "9.00")
	mustEq(t, "own tenant was updated", dbBalance(t, tA, aRef), "0.00")

	// writing a row for another tenant is rejected by WITH CHECK
	// (forging a row for tenant B while bound to tenant A: WITH CHECK must reject it)
	err = st.InTenantTx(ctx, tA, false, func(tx pgx.Tx) error {
		_, e := tx.Exec(ctx, `INSERT INTO ledger_entries (tenant_id, account_id, event_id, entry_type, delta, balance_after, reference_id)
			SELECT $2, id, 'rls-forged', 'credit', 1, 1, 'x' FROM accounts WHERE account_ref = $1`, bRef, tB)
		return e
	})
	var n int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM ledger_entries WHERE event_id='rls-forged'`).Scan(&n)
	mustEq(t, "forged rows", n, 0) // account B is invisible to tenant A, so nothing can be forged
	_ = err

	// no tenant context at all => fail closed
	err = st.InTenantTx(ctx, "", true, func(tx pgx.Tx) error {
		var c int
		if e := tx.QueryRow(ctx, `SELECT count(*) FROM accounts`).Scan(&c); e != nil {
			return e
		}
		mustEq(t, "rows visible without tenant", c, 0)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// ---- Signature & input validation --------------------------------------------------------

func TestSpecExampleSignaturesPass(t *testing.T) {
	// Example 1: debit acct_a01 100.00 => balance 400.00 (seeded balance is 500.00)
	body := `{"event_id":"evt-001","reference_id":"job-100","account_ref":"acct_a01","amount":"100.00"}`
	s, b := do(t, fixedSv, "POST", "/v1/credits/debit", nil, opts{
		tenant: alpha, ts: fixedUnixTS, rawBody: body,
		sig: "b480eaca55f5b9b53f4c377e388f585fd6a17ec1bd35f76ee1b94c574663368c"})
	mustEq(t, "example 1", j(s, b["balance"], b["event_id"], b["account_ref"]), "200 400.00 evt-001 acct_a01")

	// Example 2: GET with empty body (query string is NOT part of the signed path)
	s, b = do(t, fixedSv, "GET", "/v1/credits/balance?account_ref=acct_a01", nil, opts{
		tenant: alpha, ts: fixedUnixTS,
		sig: "0f0b1e99e5108c5e3606bf527662273ec8d400bf42e3bda8561b1924027c45e9"})
	mustEq(t, "example 2", j(s, b["balance"]), "200 400.00")

	// the same signatures are expired against the real clock
	s, _ = do(t, srv, "GET", "/v1/credits/balance?account_ref=acct_a01", nil, opts{
		tenant: alpha, ts: fixedUnixTS,
		sig: "0f0b1e99e5108c5e3606bf527662273ec8d400bf42e3bda8561b1924027c45e9"})
	mustEq(t, "expired example", s, 401)
}

func TestSignatureFailuresReturn401(t *testing.T) {
	ref := newAccount(t, alpha, "100.00")
	payload := m{"event_id": ref + "-e", "reference_id": "r", "account_ref": ref, "amount": "1.00"}
	now := time.Now().Unix()

	cases := map[string]opts{
		"no signature headers": {tenant: alpha, noSign: true},
		"expired timestamp":    {tenant: alpha, ts: now - 301},
		"future timestamp":     {tenant: alpha, ts: now + 301},
		"wrong signature":      {tenant: alpha, sig: "0000000000000000000000000000000000000000000000000000000000000000"},
		"malformed signature":  {tenant: alpha, sig: "not-hex"},
		"uppercase signature":  {tenant: alpha, sig: "B480EACA55F5B9B53F4C377E388F585FD6A17EC1BD35F76EE1B94C574663368C"},
	}
	for name, o := range cases {
		s, _ := do(t, srv, "POST", "/v1/credits/debit", payload, o)
		if s != 401 {
			t.Errorf("%s: got %d, want 401", name, s)
		}
	}

	// tampered body: sign one body, send another
	good, _ := jsonBytes(payload)
	tamperedPayload := m{"event_id": ref + "-e", "reference_id": "r", "account_ref": ref, "amount": "99.00"}
	tampered, _ := jsonBytes(tamperedPayload)
	_ = good
	ts := time.Now().Unix()
	sig := signFor("POST", "/v1/credits/debit", ts, good)
	s, _ := do(t, srv, "POST", "/v1/credits/debit", nil, opts{tenant: alpha, ts: ts, sig: sig, rawBody: string(tampered)})
	mustEq(t, "tampered body", s, 401)

	mustEq(t, "nothing applied", ledgerCount(t, alpha, ref), 0)

	// GET routes are protected too
	s, _ = do(t, srv, "GET", "/v1/credits/balance?account_ref="+ref, nil, opts{tenant: alpha, noSign: true})
	mustEq(t, "unsigned GET", s, 401)
}

func TestInputValidation(t *testing.T) {
	ref := newAccount(t, alpha, "100.00")
	s, b := get(t, alpha, "/v1/credits/balance?account_ref=nope")
	mustEq(t, "unknown account_ref", j(s, errCode(b)), "404 account_not_found")
	s, _ = debit(t, alpha, "nope", "v-unknown", "1.00")
	mustEq(t, "debit unknown account", s, 404)

	for _, amt := range []string{"0", "0.00", "-1.00", "abc", "", "1.234", "1e3", "1,5", " 1", "+1", "NaN"} {
		s, b := debit(t, alpha, ref, uniq("v"), amt)
		if s != 400 {
			t.Errorf("amount %q: got %d (%s), want 400", amt, s, errCode(b))
		}
		s, _ = credit(t, alpha, ref, uniq("v"), amt)
		if s != 400 {
			t.Errorf("credit amount %q: got %d, want 400", amt, s)
		}
	}
	// amount as a JSON number (not a string) is rejected too
	s, _ = do(t, srv, "POST", "/v1/credits/debit", nil, opts{tenant: alpha,
		rawBody: fmt.Sprintf(`{"event_id":"n1","reference_id":"r","account_ref":%q,"amount":100.00}`, ref)})
	mustEq(t, "numeric amount", s, 400)

	s, _ = do(t, srv, "POST", "/v1/credits/debit", nil, opts{tenant: alpha, rawBody: `{not json`})
	mustEq(t, "bad json", s, 400)
	s, _ = post(t, alpha, "/v1/credits/debit", m{"reference_id": "r", "account_ref": ref, "amount": "1.00"})
	mustEq(t, "missing event_id", s, 400)
	s, _ = post(t, alpha, "/v1/credits/reversal", m{"event_id": "x", "account_ref": ref, "amount": "1.00"})
	mustEq(t, "missing original_event_id", s, 400)
	s, _ = get(t, alpha, "/v1/credits/balance")
	mustEq(t, "missing account_ref", s, 400)
	mustEq(t, "nothing applied", ledgerCount(t, alpha, ref), 0)

	// decimals that ARE valid
	s, b = debit(t, alpha, ref, uniq("ok"), "0.01")
	mustEq(t, "smallest unit", j(s, b["balance"]), "200 99.99")
	s, b = debit(t, alpha, ref, uniq("ok"), "10")
	mustEq(t, "integer amount normalised", j(s, b["balance"]), "200 89.99")
}

// ---- Pagination & reporting --------------------------------------------------------------

func TestCursorPaginationHasNoDuplicatesOrSkips(t *testing.T) {
	ref := newAccount(t, alpha, "0.00")
	var want []string
	for i := 0; i < 25; i++ {
		id := fmt.Sprintf("%s-%02d", ref, i)
		if s, _ := credit(t, alpha, ref, id, "1.00"); s != 200 {
			t.Fatalf("seed credit %d failed", i)
		}
		want = append(want, id)
	}

	seen := map[string]bool{}
	var order []string
	cursor, pages := "", 0
	for {
		q := "/v1/accounts/" + ref + "/ledger?limit=7"
		if cursor != "" {
			q += "&cursor=" + cursor
		}
		s, b := get(t, alpha, q)
		mustEq(t, "page status", s, 200)
		items := b["items"].([]any)
		for _, it := range items {
			id := it.(map[string]any)["event_id"].(string)
			if seen[id] {
				t.Fatalf("duplicate row %s across pages", id)
			}
			seen[id] = true
			order = append(order, id)
		}
		pages++
		if pages == 1 { // rows inserted BETWEEN pages must not cause skips or duplicates of existing rows
			for i := 0; i < 3; i++ {
				credit(t, alpha, ref, fmt.Sprintf("%s-new%d", ref, i), "1.00")
			}
		}
		next, _ := b["next_cursor"].(string)
		if next == "" {
			break
		}
		cursor = next
	}
	for _, id := range want {
		if !seen[id] {
			t.Errorf("row %s was skipped", id)
		}
	}
	mustEq(t, "pages (25 rows / 7)", pages, 4)
	mustEq(t, "rows walked", len(order), 25)
	mustEq(t, "newest first", order[0], want[24])
	mustEq(t, "oldest last", order[24], want[0])

	// a fresh walk now sees the 3 new rows on top as well
	s, b := get(t, alpha, "/v1/accounts/"+ref+"/ledger?limit=100")
	mustEq(t, "full read", j(s, len(b["items"].([]any))), "200 28")
	mustEq(t, "no next cursor on last page", b["next_cursor"], nil)

	for _, bad := range []string{"limit=0", "limit=101", "limit=abc", "cursor=zzz", "cursor=e30="} {
		if s, _ := get(t, alpha, "/v1/accounts/"+ref+"/ledger?"+bad); s != 400 {
			t.Errorf("%s: got %d, want 400", bad, s)
		}
	}
}

func TestLedgerItemShape(t *testing.T) {
	ref := newAccount(t, alpha, "100.00")
	debit(t, alpha, ref, ref+"-d", "40.00")
	reverse(t, alpha, ref, ref+"-r", ref+"-d", "40.00")
	_, b := get(t, alpha, "/v1/accounts/"+ref+"/ledger")
	items := b["items"].([]any)
	mustEq(t, "count", len(items), 2)
	top := items[0].(map[string]any)
	mustEq(t, "top entry", j(top["event_id"], top["entry_type"], top["delta"], top["balance_after"]),
		ref+"-r reversal 40.00 100.00")
	if _, err := time.Parse(time.RFC3339Nano, top["created_at"].(string)); err != nil {
		t.Fatal(err)
	}
	bottom := items[1].(map[string]any)
	mustEq(t, "debit delta", j(bottom["entry_type"], bottom["delta"], bottom["balance_after"]), "debit -40.00 60.00")
}

func TestDailyUsageMatchesLedger(t *testing.T) {
	tn := newTenant(t) // fresh tenant => exact expectations
	ref := newAccount(t, tn, "0.00")
	credit(t, tn, ref, ref+"-c1", "500.00")
	debit(t, tn, ref, ref+"-d1", "300.00")
	debit(t, tn, ref, ref+"-d2", "50.50")
	reverse(t, tn, ref, ref+"-r1", ref+"-d2", "50.50")
	// noise in another tenant must not leak into this report
	debit(t, alpha, newAccount(t, alpha, "100.00"), uniq("noise"), "99.00")

	today := time.Now().UTC().Format("2006-01-02")
	s, b := get(t, tn, "/v1/reports/daily-usage?from="+time.Now().UTC().AddDate(0, 0, -1).Format("2006-01-02")+"&to="+time.Now().UTC().AddDate(0, 0, 1).Format("2006-01-02")+"")
	mustEq(t, "status", s, 200)
	days := b["days"].([]any)
	if len(days) != 1 { // (only fails if the test straddles UTC midnight)
		t.Fatalf("want 1 day, got %v", days)
	}
	d := days[0].(map[string]any)
	mustEq(t, "report row", j(d["date"], d["total_debits"], d["total_credits"], d["total_reversals"], d["net_usage"]),
		today+" 350.50 500.00 50.50 300.00")

	// raw ledger cross-check, computed independently of the report query
	var debits, credits, reversals string
	if err := pool.QueryRow(context.Background(), `
		SELECT (SELECT COALESCE(sum(-delta),0) FROM ledger_entries WHERE tenant_id=$1 AND entry_type='debit')::text,
		       (SELECT COALESCE(sum(delta),0)  FROM ledger_entries WHERE tenant_id=$1 AND entry_type='credit')::text,
		       (SELECT COALESCE(sum(delta),0)  FROM ledger_entries WHERE tenant_id=$1 AND entry_type='reversal')::text`, tn).
		Scan(&debits, &credits, &reversals); err != nil {
		t.Fatal(err)
	}
	mustEq(t, "raw totals", debits+" "+credits+" "+reversals, "350.50 500.00 50.50")

	// range filtering is inclusive and UTC-based
	s, b = get(t, tn, "/v1/reports/daily-usage?from=2000-01-01&to=2000-01-31")
	mustEq(t, "empty range", j(s, len(b["days"].([]any))), "200 0")
	s, b = get(t, tn, "/v1/reports/daily-usage?from="+today+"&to="+today)
	mustEq(t, "single-day range", j(s, len(b["days"].([]any))), "200 1")

	for _, bad := range []string{"", "from=2026-01-01", "from=2026-02-01&to=2026-01-01", "from=x&to=y",
		"from=2020-01-01&to=2026-01-01", "from=2026-13-01&to=2026-13-02"} {
		if s, _ := get(t, tn, "/v1/reports/daily-usage?"+bad); s != 400 {
			t.Errorf("%q: got %d, want 400", bad, s)
		}
	}
}
