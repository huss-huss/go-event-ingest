// Command query-api serves tenant-scoped analytics from ClickHouse rollups.
// It is separate from ingest-api so analytics load and ClickHouse outages
// can never slow down or break ingestion.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/huss-huss/go-event-ingest/internal/auth"
	"github.com/huss-huss/go-event-ingest/internal/chsink"
	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/health"
	"github.com/huss-huss/go-event-ingest/internal/query"
	"github.com/huss-huss/go-event-ingest/internal/server"
	"github.com/huss-huss/go-event-ingest/internal/telemetry"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	env := config.FromOS()
	addr := env.String("HTTP_ADDR", ":8082")
	tenantsJSON := env.String("TENANTS_JSON", "")
	chcfg := chsink.Config{
		Addr:     strings.Split(env.String("CLICKHOUSE_ADDR", "localhost:9000"), ","),
		Database: env.String("CLICKHOUSE_DB", "events"),
		Username: env.String("CLICKHOUSE_USER", "reader"), // read-only user
		Password: env.String("CLICKHOUSE_PASSWORD", ""),
	}
	queryTimeout := env.Duration("QUERY_TIMEOUT", 10*time.Second)
	qps := env.Float("QUERY_RPS_PER_TENANT", 5)
	qburst := env.Int("QUERY_BURST_PER_TENANT", 20)
	maxConc := env.Int("QUERY_MAX_CONCURRENT", 8)
	metricsAddr := env.String("METRICS_ADDR", ":9100")
	drainDelay := env.Duration("DRAIN_DELAY", 5*time.Second)
	// Every admitted query must get a connection at once (no hidden 5s pool
	// wait), plus one for the readiness ping.
	chcfg.MaxConns = maxConc + 1
	if err := env.Err(); err != nil {
		return err
	}
	tenants, err := auth.ParseTenants(tenantsJSON)
	if err != nil {
		return fmt.Errorf("TENANTS_JSON: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	store, err := chsink.OpenRetry(ctx, chcfg, 30, 2*time.Second, func(n int, err error) {
		log.Warn("clickhouse not ready, retrying", "attempt", n, "err", err)
	})
	if err != nil {
		return fmt.Errorf("clickhouse: %w", err)
	}
	defer func() { _ = store.Close() }()

	hc := health.New(2 * time.Second)
	hc.Add("clickhouse", health.UntilFirstSuccess(store.Ping))
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", hc.Live)
	mux.HandleFunc("GET /readyz", hc.Ready)
	authn := auth.New(tenants)
	h := &query.Handler{Q: &query.ClickHouse{Conn: store.Conn()}, Log: log, Now: time.Now}
	ids := make([]string, len(tenants))
	for i, t := range tenants {
		ids[i] = t.ID
	}
	h.Register(mux, func(next http.Handler) http.Handler {
		guarded := query.Guard(http.TimeoutHandler(next, queryTimeout, `{"error":"query timeout"}`), ids, qps, qburst, maxConc)
		return authn.Middleware(guarded)
	})

	reg := telemetry.NewRegistry()
	handler := telemetry.NewHTTPMetrics(reg).Wrap(mux)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return server.Run(gctx, log, handler, server.Options{Addr: addr, ReadTimeout: 5 * time.Second,
			WriteTimeout: queryTimeout + 5*time.Second, IdleTimeout: 60 * time.Second,
			DrainDelay: drainDelay, ShutdownTimeout: 15 * time.Second, OnDrain: hc.SetDraining})
	})
	g.Go(func() error {
		return server.Run(gctx, log, telemetry.AdminMux(reg), server.Options{Addr: metricsAddr,
			ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, DrainDelay: drainDelay, ShutdownTimeout: 5 * time.Second})
	})
	return g.Wait()
}
