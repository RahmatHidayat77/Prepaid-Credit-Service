package store

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Balance returns the current balance of a tenant's account.
func (s *Store) Balance(ctx context.Context, tenantID, accountRef string) (string, error) {
	var bal string
	err := s.InTenantTx(ctx, tenantID, true, func(tx pgx.Tx) error {
		e := tx.QueryRow(ctx,
			`SELECT balance::text FROM accounts WHERE tenant_id = $1 AND account_ref = $2`,
			tenantID, accountRef).Scan(&bal)
		if errors.Is(e, pgx.ErrNoRows) {
			return ErrAccountNotFound
		}
		return e
	})
	return bal, err
}

// ---- keyset pagination -------------------------------------------------------------------

// Cursor is the position of the last row of a page: (created_at, id), microsecond precision.
type Cursor struct {
	T  int64 `json:"t"`
	ID int64 `json:"id"`
}

func EncodeCursor(c Cursor) string {
	b, _ := json.Marshal(c)
	return base64.URLEncoding.EncodeToString(b)
}

func DecodeCursor(s string) (Cursor, error) {
	var c Cursor
	b, err := base64.URLEncoding.DecodeString(s)
	if err != nil || json.Unmarshal(b, &c) != nil || c.ID <= 0 {
		return Cursor{}, ErrInvalidCursor
	}
	return c, nil
}

type LedgerItem struct {
	EventID      string
	EntryType    string
	Delta        string
	BalanceAfter string
	CreatedAt    time.Time
}

// Ledger returns up to limit rows ordered by (created_at DESC, id DESC), strictly after cur.
// next is non-nil when more rows exist.
func (s *Store) Ledger(ctx context.Context, tenantID, accountRef string, limit int, cur *Cursor) (items []LedgerItem, next *Cursor, err error) {
	err = s.InTenantTx(ctx, tenantID, true, func(tx pgx.Tx) error {
		var acctID string
		e := tx.QueryRow(ctx, `SELECT id::text FROM accounts WHERE tenant_id = $1 AND account_ref = $2`,
			tenantID, accountRef).Scan(&acctID)
		if errors.Is(e, pgx.ErrNoRows) {
			return ErrAccountNotFound
		}
		if e != nil {
			return e
		}

		const cols = `SELECT id, event_id, entry_type, delta::text, balance_after::text, created_at
			FROM ledger_entries WHERE tenant_id = $1 AND account_id = $2::uuid`
		const order = ` ORDER BY created_at DESC, id DESC LIMIT `
		var rows pgx.Rows
		if cur == nil {
			rows, e = tx.Query(ctx, cols+order+`$3`, tenantID, acctID, limit+1)
		} else {
			rows, e = tx.Query(ctx, cols+` AND (created_at, id) < ($3::timestamptz, $4::bigint)`+order+`$5`,
				tenantID, acctID, time.UnixMicro(cur.T).UTC(), cur.ID, limit+1)
		}
		if e != nil {
			return e
		}
		defer rows.Close()

		var ids []int64
		for rows.Next() {
			var it LedgerItem
			var id int64
			if e := rows.Scan(&id, &it.EventID, &it.EntryType, &it.Delta, &it.BalanceAfter, &it.CreatedAt); e != nil {
				return e
			}
			items = append(items, it)
			ids = append(ids, id)
		}
		if e := rows.Err(); e != nil {
			return e
		}
		if len(items) > limit {
			items, ids = items[:limit], ids[:limit]
			last := items[limit-1]
			next = &Cursor{T: last.CreatedAt.UnixMicro(), ID: ids[limit-1]}
		}
		return nil
	})
	return items, next, err
}

// ---- reporting ---------------------------------------------------------------------------

type DayUsage struct {
	Date, TotalDebits, TotalCredits, TotalReversals, NetUsage string
}

// DailyUsage aggregates UTC days in [from, to] (YYYY-MM-DD, inclusive) for one tenant.
// Served by ledger_tenant_day_idx (tenant_id, created_at) INCLUDE (entry_type, delta).
func (s *Store) DailyUsage(ctx context.Context, tenantID, from, to string) ([]DayUsage, error) {
	days := []DayUsage{}
	err := s.InTenantTx(ctx, tenantID, true, func(tx pgx.Tx) error {
		rows, e := tx.Query(ctx, `
			SELECT (created_at AT TIME ZONE 'UTC')::date::text,
			       COALESCE(SUM(-delta) FILTER (WHERE entry_type = 'debit'),    0.00)::text,
			       COALESCE(SUM( delta) FILTER (WHERE entry_type = 'credit'),   0.00)::text,
			       COALESCE(SUM( delta) FILTER (WHERE entry_type = 'reversal'), 0.00)::text,
			       (COALESCE(SUM(-delta) FILTER (WHERE entry_type = 'debit'),    0.00)
			      - COALESCE(SUM( delta) FILTER (WHERE entry_type = 'reversal'), 0.00))::text
			FROM ledger_entries
			WHERE tenant_id = $1
			  AND created_at >= ($2::date)::timestamp AT TIME ZONE 'UTC'
			  AND created_at <  (($3::date + 1)::timestamp AT TIME ZONE 'UTC')
			GROUP BY 1 ORDER BY 1`, tenantID, from, to)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var d DayUsage
			if e := rows.Scan(&d.Date, &d.TotalDebits, &d.TotalCredits, &d.TotalReversals, &d.NetUsage); e != nil {
				return e
			}
			days = append(days, d)
		}
		return rows.Err()
	})
	return days, err
}

// ---- reconciliation ----------------------------------------------------------------------

type Reconciliation struct {
	AccountRef      string
	StoredBalance   string
	ComputedBalance string // initial_balance + SUM(ledger_entries.delta)
	Drift           string // stored - computed
	Consistent      bool
}

// Reconcile compares stored balances with initial_balance + SUM(delta) in ONE statement
// (a single snapshot) for every account of the tenant, or only accountRef when non-empty.
func (s *Store) Reconcile(ctx context.Context, tenantID, accountRef string) ([]Reconciliation, error) {
	out := []Reconciliation{}
	err := s.InTenantTx(ctx, tenantID, true, func(tx pgx.Tx) error {
		rows, e := tx.Query(ctx, `
			SELECT a.account_ref, a.balance::text, c.computed::text, (a.balance - c.computed)::text, a.balance = c.computed
			FROM accounts a
			CROSS JOIN LATERAL (
				SELECT a.initial_balance + COALESCE(SUM(l.delta), 0.00) AS computed
				FROM ledger_entries l
				WHERE l.account_id = a.id AND l.tenant_id = a.tenant_id) c
			WHERE a.tenant_id = $1 AND ($2::text = '' OR a.account_ref = $2)
			ORDER BY a.account_ref`, tenantID, accountRef)
		if e != nil {
			return e
		}
		defer rows.Close()
		for rows.Next() {
			var r Reconciliation
			if e := rows.Scan(&r.AccountRef, &r.StoredBalance, &r.ComputedBalance, &r.Drift, &r.Consistent); e != nil {
				return e
			}
			out = append(out, r)
		}
		return rows.Err()
	})
	if err == nil && accountRef != "" && len(out) == 0 {
		return nil, ErrAccountNotFound
	}
	return out, err
}
