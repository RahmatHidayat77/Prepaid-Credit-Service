package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Mutation is one balance change. Amount must already be canonical (see package money).
type Mutation struct {
	EventID         string
	ReferenceID     string // unused for reversals (copied from the original debit)
	AccountRef      string
	Amount          string
	OriginalEventID string // reversals only
}

// Result is the API response body of a mutation (also what an idempotent replay returns).
type Result struct {
	EventID    string
	AccountRef string
	Balance    string
}

func (s *Store) Debit(ctx context.Context, tenantID string, m Mutation) (Result, error) {
	return s.mutate(ctx, tenantID, "debit", m)
}

func (s *Store) Credit(ctx context.Context, tenantID string, m Mutation) (Result, error) {
	return s.mutate(ctx, tenantID, "credit", m)
}

func (s *Store) Reverse(ctx context.Context, tenantID string, m Mutation) (Result, error) {
	return s.mutate(ctx, tenantID, "reversal", m)
}

func (s *Store) mutate(ctx context.Context, tenantID, typ string, m Mutation) (Result, error) {
	var (
		res Result
		err error
	)
	for attempt := 0; attempt < 3; attempt++ {
		err = s.InTenantTx(ctx, tenantID, false, func(tx pgx.Tx) error {
			var e error
			res, e = applyMutation(ctx, tx, tenantID, typ, m)
			return e
		})
		if !errors.Is(err, errRetry) {
			break
		}
	}
	return res, err
}

type ledgerRow struct {
	accountID    string
	entryType    string
	delta        string
	reference    string
	balanceAfter string
	original     *string
}

func findEvent(ctx context.Context, tx pgx.Tx, tenantID, eventID string) (*ledgerRow, error) {
	var r ledgerRow
	err := tx.QueryRow(ctx, `
		SELECT account_id::text, entry_type, delta::text, reference_id, balance_after::text, original_event_id
		FROM ledger_entries WHERE tenant_id = $1 AND event_id = $2`, tenantID, eventID).
		Scan(&r.accountID, &r.entryType, &r.delta, &r.reference, &r.balanceAfter, &r.original)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &r, err
}

func samePtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// applyMutation is the whole money-moving critical section. Order matters:
//
//  1. lock the account row (SELECT ... FOR UPDATE) -> all writers of one account are serialised;
//  2. look the event up AFTER the lock, so a concurrent duplicate that just committed is seen
//     (READ COMMITTED takes a fresh snapshot per statement) -> exactly-once effect;
//  3. validate, update balance, append ledger row, all in the same transaction.
func applyMutation(ctx context.Context, tx pgx.Tx, tenantID, typ string, m Mutation) (Result, error) {
	var acctID string
	err := tx.QueryRow(ctx,
		`SELECT id::text FROM accounts WHERE tenant_id = $1 AND account_ref = $2 FOR UPDATE`,
		tenantID, m.AccountRef).Scan(&acctID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Result{}, ErrAccountNotFound
	}
	if err != nil {
		return Result{}, err
	}

	wantDelta := m.Amount
	if typ == "debit" {
		wantDelta = "-" + m.Amount
	}
	var original *string
	if typ == "reversal" {
		o := m.OriginalEventID
		original = &o
	}

	// Idempotency: same event_id + same payload => replay the original response; otherwise conflict.
	if ev, err := findEvent(ctx, tx, tenantID, m.EventID); err != nil {
		return Result{}, err
	} else if ev != nil {
		same := ev.accountID == acctID && ev.entryType == typ && ev.delta == wantDelta &&
			samePtr(ev.original, original) && (typ == "reversal" || ev.reference == m.ReferenceID)
		if !same {
			return Result{}, ErrIdempotencyConflict
		}
		return Result{EventID: m.EventID, AccountRef: m.AccountRef, Balance: ev.balanceAfter}, nil
	}

	reference := m.ReferenceID
	if typ == "reversal" {
		orig, err := findEvent(ctx, tx, tenantID, m.OriginalEventID)
		if err != nil {
			return Result{}, err
		}
		if orig == nil || orig.entryType != "debit" {
			return Result{}, ErrOriginalNotFound
		}
		if orig.accountID != acctID {
			return Result{}, ErrOriginalAccountMismatch
		}
		if orig.delta != "-"+m.Amount {
			return Result{}, ErrReversalAmountMismatch
		}
		var reversed bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM ledger_entries
			               WHERE tenant_id = $1 AND entry_type = 'reversal' AND original_event_id = $2)`,
			tenantID, m.OriginalEventID).Scan(&reversed); err != nil {
			return Result{}, err
		}
		if reversed {
			return Result{}, ErrAlreadyReversed
		}
		reference = orig.reference
	}

	var newBalance string
	if typ == "debit" {
		// Guarded update: the row is already locked, the predicate makes overdraft impossible.
		err = tx.QueryRow(ctx, `
			UPDATE accounts SET balance = balance - $1::text::numeric
			WHERE id = $2::uuid AND tenant_id = $3 AND balance >= $1::text::numeric
			RETURNING balance::text`, m.Amount, acctID, tenantID).Scan(&newBalance)
		if errors.Is(err, pgx.ErrNoRows) {
			return Result{}, ErrInsufficientCredits
		}
	} else {
		err = tx.QueryRow(ctx, `
			UPDATE accounts SET balance = balance + $1::text::numeric
			WHERE id = $2::uuid AND tenant_id = $3
			RETURNING balance::text`, m.Amount, acctID, tenantID).Scan(&newBalance)
	}
	if err != nil {
		return Result{}, err
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO ledger_entries
			(tenant_id, account_id, event_id, entry_type, delta, balance_after, reference_id, original_event_id)
		VALUES ($1, $2::uuid, $3, $4, $5::text::numeric, $6::text::numeric, $7, $8)`,
		tenantID, acctID, m.EventID, typ, wantDelta, newBalance, reference, original)
	if err != nil {
		if constraint, ok := isUniqueViolation(err); ok {
			switch constraint {
			case "ledger_one_reversal_per_debit":
				return Result{}, ErrAlreadyReversed
			case "ledger_event_unique":
				// Same event_id raced in via a different account row; redo and let findEvent decide.
				return Result{}, errRetry
			}
		}
		return Result{}, err
	}
	return Result{EventID: m.EventID, AccountRef: m.AccountRef, Balance: newBalance}, nil
}
