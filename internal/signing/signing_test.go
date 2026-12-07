package signing

import (
	"errors"
	"testing"
	"time"
)

var (
	secret = []byte("test-signing-secret-do-not-use-in-prod")
	now    = time.Unix(1767225600, 0)
)

const (
	body1 = `{"event_id":"evt-001","reference_id":"job-100","account_ref":"acct_a01","amount":"100.00"}`
	sig1  = "b480eaca55f5b9b53f4c377e388f585fd6a17ec1bd35f76ee1b94c574663368c"
	sig2  = "0f0b1e99e5108c5e3606bf527662273ec8d400bf42e3bda8561b1924027c45e9"
)

func TestExampleVectorsFromSpec(t *testing.T) {
	if got := Sign(secret, "POST", "/v1/credits/debit", "1767225600", []byte(body1)); got != sig1 {
		t.Fatalf("example 1: got %s", got)
	}
	if got := Sign(secret, "GET", "/v1/credits/balance", "1767225600", nil); got != sig2 {
		t.Fatalf("example 2: got %s", got)
	}
	if err := Verify(secret, now, "POST", "/v1/credits/debit", "1767225600", sig1, []byte(body1)); err != nil {
		t.Fatalf("verify 1: %v", err)
	}
	if err := Verify(secret, now, "GET", "/v1/credits/balance", "1767225600", sig2, nil); err != nil {
		t.Fatalf("verify 2: %v", err)
	}
}

func TestVerifyFailures(t *testing.T) {
	cases := []struct {
		name    string
		ts, sig string
		body    []byte
		now     time.Time
		want    error
	}{
		{"missing ts", "", sig1, []byte(body1), now, ErrMissing},
		{"missing sig", "1767225600", "", []byte(body1), now, ErrMissing},
		{"non-numeric ts", "abc", sig1, []byte(body1), now, ErrMalformed},
		{"negative ts", "-5", sig1, []byte(body1), now, ErrMalformed},
		{"short sig", "1767225600", "abcd", []byte(body1), now, ErrMalformed},
		{"uppercase sig", "1767225600", "B480EACA55F5B9B53F4C377E388F585FD6A17EC1BD35F76EE1B94C574663368C", []byte(body1), now, ErrMalformed},
		{"expired (past)", "1767225600", sig1, []byte(body1), now.Add(MaxSkew + time.Second), ErrExpired},
		{"expired (future)", "1767225600", sig1, []byte(body1), now.Add(-MaxSkew - time.Second), ErrExpired},
		{"tampered body", "1767225600", sig1, []byte(body1 + " "), now, ErrMismatch},
		{"wrong sig", "1767225600", sig2, []byte(body1), now, ErrMismatch},
	}
	for _, c := range cases {
		if err := Verify(secret, c.now, "POST", "/v1/credits/debit", c.ts, c.sig, c.body); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, err, c.want)
		}
	}
	// boundary: exactly MaxSkew is still accepted
	if err := Verify(secret, now.Add(MaxSkew), "POST", "/v1/credits/debit", "1767225600", sig1, []byte(body1)); err != nil {
		t.Errorf("boundary: %v", err)
	}
}
