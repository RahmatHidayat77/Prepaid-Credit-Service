// Package store contains all SQL. Every method runs inside a tenant-scoped transaction:
//
//	SET LOCAL ROLE app_rls            -- a role subject to row-level security
//	set_config('app.tenant_id', t, true)
//
// and ALSO filters on tenant_id explicitly, so isolation does not depend on a single mechanism.
package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrAccountNotFound         = errors.New("account not found")
	ErrInsufficientCredits     = errors.New("insufficient credits")
	ErrIdempotencyConflict     = errors.New("event_id already used with a different payload")
	ErrOriginalNotFound        = errors.New("original debit event not found")
	ErrAlreadyReversed         = errors.New("original event was already reversed")
	ErrOriginalAccountMismatch = errors.New("original event belongs to a different account")
	ErrReversalAmountMismatch  = errors.New("reversal amount differs from the original debit")
	ErrInvalidCursor           = errors.New("invalid cursor")

	errRetry = errors.New("retry transaction") // lost an insert race on (tenant_id, event_id)
)

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// TenantExists reports whether id is a known tenant. tenants carries no secrets and has no RLS.
func (s *Store) TenantExists(ctx context.Context, id string) (bool, error) {
	var ok bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tenants WHERE id = $1)`, id).Scan(&ok)
	return ok, err
}

// TenantIDs lists all tenants (used by the reconcile CLI).
func (s *Store) TenantIDs(ctx context.Context) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT id FROM tenants ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// InTenantTx runs fn in a transaction bound to one tenant. readOnly transactions use
// REPEATABLE READ so multi-statement reads see a single snapshot.
func (s *Store) InTenantTx(ctx context.Context, tenantID string, readOnly bool, fn func(tx pgx.Tx) error) error {
	opts := pgx.TxOptions{}
	if readOnly {
		opts.AccessMode = pgx.ReadOnly
		opts.IsoLevel = pgx.RepeatableRead
	}
	tx, err := s.pool.BeginTx(ctx, opts)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SET LOCAL ROLE app_rls`); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenantID); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func isUniqueViolation(err error) (string, bool) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return pgErr.ConstraintName, true
	}
	return "", false
}
