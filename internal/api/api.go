// Package api is the HTTP layer: signature verification, tenant context, validation, JSON.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/money"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/signing"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/store"
)

const (
	maxBody       = 1 << 20
	maxIDLen      = 128
	maxReportDays = 366
	defaultLimit  = 20
	maxLimit      = 100
)

type Config struct {
	Secret []byte
	Now    func() time.Time // injectable clock (tests use it to replay the spec's fixed timestamp)
}

type Server struct {
	st  *store.Store
	cfg Config
	log *slog.Logger
}

type tenantKey struct{}

// New builds the router. /v1/credits/* needs a valid signature AND tenant; Section 5 routes need a valid tenant.
func New(st *store.Store, cfg Config, log *slog.Logger) http.Handler {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if log == nil {
		log = slog.Default()
	}
	s := &Server{st: st, cfg: cfg, log: log}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })

	mux.HandleFunc("GET /v1/credits/balance", s.signed(s.tenant(s.balance)))
	mux.HandleFunc("POST /v1/credits/debit", s.signed(s.tenant(s.mutation("debit"))))
	mux.HandleFunc("POST /v1/credits/credit", s.signed(s.tenant(s.mutation("credit"))))
	mux.HandleFunc("POST /v1/credits/reversal", s.signed(s.tenant(s.mutation("reversal"))))

	mux.HandleFunc("GET /v1/accounts/{account_ref}/ledger", s.tenant(s.ledger))
	mux.HandleFunc("GET /v1/accounts/{account_ref}/reconcile", s.tenant(s.reconcile))
	mux.HandleFunc("GET /v1/reports/daily-usage", s.tenant(s.dailyUsage))
	return s.recoverer(mux)
}

// ---- middleware --------------------------------------------------------------------------

func (s *Server) recoverer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				s.log.Error("panic", "value", v)
				writeErr(w, 500, "internal_error", "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// signed verifies X-Timestamp / X-Signature over the raw body, then restores the body for the handler.
func (s *Server) signed(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			writeErr(w, 400, "invalid_body", "could not read request body")
			return
		}
		err = signing.Verify(s.cfg.Secret, s.cfg.Now(), r.Method, r.URL.Path,
			r.Header.Get("X-Timestamp"), r.Header.Get("X-Signature"), body)
		if err != nil {
			// One generic message: do not tell the caller which check failed.
			writeErr(w, 401, "invalid_signature", "invalid or missing request signature")
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		next(w, r)
	}
}

// tenant requires a known X-Tenant-ID and puts it in the request context.
func (s *Server) tenant(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Tenant-ID")
		if id == "" {
			writeErr(w, 401, "missing_tenant", "X-Tenant-ID header is required")
			return
		}
		ok, err := s.st.TenantExists(r.Context(), id)
		if err != nil {
			s.fail(w, err)
			return
		}
		if !ok {
			writeErr(w, 401, "unknown_tenant", "unknown tenant")
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), tenantKey{}, id)), id)
	}
}

// ---- handlers ----------------------------------------------------------------------------

func (s *Server) balance(w http.ResponseWriter, r *http.Request, tenant string) {
	ref := r.URL.Query().Get("account_ref")
	if !validID(ref) {
		writeErr(w, 400, "invalid_request", "account_ref query parameter is required")
		return
	}
	bal, err := s.st.Balance(r.Context(), tenant, ref)
	if err != nil {
		s.fail(w, err)
		return
	}
	writeJSON(w, 200, map[string]string{"account_ref": ref, "balance": bal})
}

type mutationRequest struct {
	EventID         string `json:"event_id"`
	ReferenceID     string `json:"reference_id"`
	AccountRef      string `json:"account_ref"`
	Amount          string `json:"amount"`
	OriginalEventID string `json:"original_event_id"`
}

func (s *Server) mutation(kind string) func(http.ResponseWriter, *http.Request, string) {
	return func(w http.ResponseWriter, r *http.Request, tenant string) {
		var req mutationRequest
		if err := decodeJSON(r, &req); err != nil {
			writeErr(w, 400, "invalid_request", "body must be a JSON object with string fields")
			return
		}
		fields := map[string]string{"event_id": req.EventID, "account_ref": req.AccountRef}
		if kind == "reversal" {
			fields["original_event_id"] = req.OriginalEventID
		} else {
			fields["reference_id"] = req.ReferenceID
		}
		for name, v := range fields {
			if !validID(v) {
				writeErr(w, 400, "invalid_request", name+" is required (1-128 printable characters)")
				return
			}
		}
		amount, err := money.Parse(req.Amount)
		if err != nil {
			writeErr(w, 400, "invalid_amount", err.Error())
			return
		}
		m := store.Mutation{EventID: req.EventID, ReferenceID: req.ReferenceID, AccountRef: req.AccountRef,
			Amount: amount, OriginalEventID: req.OriginalEventID}

		var res store.Result
		switch kind {
		case "debit":
			res, err = s.st.Debit(r.Context(), tenant, m)
		case "credit":
			res, err = s.st.Credit(r.Context(), tenant, m)
		default:
			res, err = s.st.Reverse(r.Context(), tenant, m)
		}
		if err != nil {
			s.fail(w, err)
			return
		}
		writeJSON(w, 200, map[string]string{"event_id": res.EventID, "account_ref": res.AccountRef, "balance": res.Balance})
	}
}

func (s *Server) ledger(w http.ResponseWriter, r *http.Request, tenant string) {
	ref := r.PathValue("account_ref")
	limit := defaultLimit
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > maxLimit {
			writeErr(w, 400, "invalid_request", "limit must be an integer between 1 and 100")
			return
		}
		limit = n
	}
	var cur *store.Cursor
	if v := r.URL.Query().Get("cursor"); v != "" {
		c, err := store.DecodeCursor(v)
		if err != nil {
			writeErr(w, 400, "invalid_cursor", "cursor is invalid")
			return
		}
		cur = &c
	}
	items, next, err := s.st.Ledger(r.Context(), tenant, ref, limit, cur)
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]map[string]string, 0, len(items))
	for _, it := range items {
		out = append(out, map[string]string{
			"event_id": it.EventID, "entry_type": it.EntryType, "delta": it.Delta,
			"balance_after": it.BalanceAfter, "created_at": it.CreatedAt.UTC().Format(time.RFC3339Nano),
		})
	}
	var nextCursor *string
	if next != nil {
		c := store.EncodeCursor(*next)
		nextCursor = &c
	}
	writeJSON(w, 200, map[string]any{"items": out, "next_cursor": nextCursor})
}

func (s *Server) dailyUsage(w http.ResponseWriter, r *http.Request, tenant string) {
	const layout = "2006-01-02"
	from, e1 := time.Parse(layout, r.URL.Query().Get("from"))
	to, e2 := time.Parse(layout, r.URL.Query().Get("to"))
	if e1 != nil || e2 != nil || to.Before(from) || to.Sub(from) > maxReportDays*24*time.Hour {
		writeErr(w, 400, "invalid_request", "from and to must be YYYY-MM-DD, from <= to, at most 366 days apart")
		return
	}
	days, err := s.st.DailyUsage(r.Context(), tenant, from.Format(layout), to.Format(layout))
	if err != nil {
		s.fail(w, err)
		return
	}
	out := make([]map[string]string, 0, len(days))
	for _, d := range days {
		out = append(out, map[string]string{"date": d.Date, "total_debits": d.TotalDebits,
			"total_credits": d.TotalCredits, "total_reversals": d.TotalReversals, "net_usage": d.NetUsage})
	}
	writeJSON(w, 200, map[string]any{"days": out})
}

func (s *Server) reconcile(w http.ResponseWriter, r *http.Request, tenant string) {
	ref := r.PathValue("account_ref")
	rs, err := s.st.Reconcile(r.Context(), tenant, ref)
	if err != nil {
		s.fail(w, err)
		return
	}
	x := rs[0]
	writeJSON(w, 200, map[string]any{"account_ref": x.AccountRef, "stored_balance": x.StoredBalance,
		"computed_balance": x.ComputedBalance, "drift": x.Drift, "consistent": x.Consistent})
}

// ---- helpers -----------------------------------------------------------------------------

func (s *Server) fail(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrAccountNotFound):
		writeErr(w, 404, "account_not_found", "account not found")
	case errors.Is(err, store.ErrInsufficientCredits):
		writeErr(w, 409, "insufficient_credits", "balance would go below zero")
	case errors.Is(err, store.ErrIdempotencyConflict):
		writeErr(w, 409, "idempotency_conflict", "event_id was already used with a different payload")
	case errors.Is(err, store.ErrOriginalNotFound):
		writeErr(w, 404, "original_event_not_found", "original_event_id does not exist or is not a debit")
	case errors.Is(err, store.ErrAlreadyReversed):
		writeErr(w, 409, "already_reversed", "original event was already reversed")
	case errors.Is(err, store.ErrOriginalAccountMismatch):
		writeErr(w, 409, "original_account_mismatch", "original event belongs to a different account")
	case errors.Is(err, store.ErrReversalAmountMismatch):
		writeErr(w, 409, "reversal_amount_mismatch", "amount must equal the original debit")
	default:
		s.log.Error("request failed", "err", err)
		writeErr(w, 500, "internal_error", "internal error")
	}
}

func validID(v string) bool {
	if v == "" || len(v) > maxIDLen {
		return false
	}
	for _, c := range v {
		if c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

func decodeJSON(r *http.Request, dst any) error {
	b, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, maxBody))
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}
