// Command server runs the prepaid-credit HTTP service.
//
//	server            start the API (applies migrations + seed first; idempotent)
//	server migrate    apply migrations + seed and exit
//	server reconcile  check every account of every tenant; exit 1 on any drift
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/api"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/db"
	"github.com/RahmatHidayat77/Prepaid-Credit-Service/internal/store"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cmd, log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cmd string, log *slog.Logger) error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return err
	}
	// Unnamed statements only: works behind PgBouncer in transaction-pooling mode.
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := waitForDB(ctx, pool); err != nil {
		return err
	}
	if err := db.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	st := store.New(pool)

	switch cmd {
	case "migrate":
		log.Info("migrations applied")
		return nil
	case "reconcile":
		return reconcileAll(ctx, st)
	case "serve":
		return serve(ctx, st, log)
	default:
		return fmt.Errorf("unknown command %q (use serve|migrate|reconcile)", cmd)
	}
}

func waitForDB(ctx context.Context, pool *pgxpool.Pool) error {
	var err error
	for i := 0; i < 30; i++ {
		if err = pool.Ping(ctx); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return fmt.Errorf("database not reachable: %w", err)
}

func serve(ctx context.Context, st *store.Store, log *slog.Logger) error {
	secret := os.Getenv("SIGNING_SECRET")
	if secret == "" {
		return errors.New("SIGNING_SECRET is required")
	}
	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           api.New(st, api.Config{Secret: []byte(secret)}, log),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	log.Info("listening", "addr", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func reconcileAll(ctx context.Context, st *store.Store) error {
	tenants, err := st.TenantIDs(ctx)
	if err != nil {
		return err
	}
	bad := 0
	for _, t := range tenants {
		rs, err := st.Reconcile(ctx, t, "")
		if err != nil {
			return err
		}
		for _, r := range rs {
			status := "OK"
			if !r.Consistent {
				status, bad = "DRIFT", bad+1
			}
			fmt.Printf("%-6s tenant=%s account=%s stored=%s computed=%s drift=%s\n",
				status, t, r.AccountRef, r.StoredBalance, r.ComputedBalance, r.Drift)
		}
	}
	if bad > 0 {
		return fmt.Errorf("%d account(s) out of balance", bad)
	}
	return nil
}
