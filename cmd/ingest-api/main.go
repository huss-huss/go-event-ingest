// Command ingest-api accepts batches of client events over HTTP and
// publishes them to the event stream.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/admission"
	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/auth"
	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/event"
	"github.com/huss-huss/go-event-ingest/internal/health"
	"github.com/huss-huss/go-event-ingest/internal/ratelimit"
	"github.com/huss-huss/go-event-ingest/internal/server"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	env := config.FromOS()
	addr := env.String("HTTP_ADDR", ":8080")
	drainDelay := env.Duration("DRAIN_DELAY", 5*time.Second)
	shutdownTimeout := env.Duration("SHUTDOWN_TIMEOUT", 20*time.Second)
	tenantsJSON := env.String("TENANTS_JSON", "")
	maxInFlight := int64(env.Int("MAX_INFLIGHT_EVENTS", 50_000))
	admitWait := env.Duration("ADMIT_WAIT", 100*time.Millisecond)
	retryAfter := env.Duration("RETRY_AFTER", 2*time.Second)
	if err := env.Err(); err != nil {
		return err
	}
	if drainDelay < 0 || shutdownTimeout <= 0 {
		return fmt.Errorf("DRAIN_DELAY must be >= 0 and SHUTDOWN_TIMEOUT > 0")
	}
	tenants, err := auth.ParseTenants(tenantsJSON)
	if err != nil {
		return fmt.Errorf("TENANTS_JSON: %w", err)
	}
	for _, t := range tenants {
		if t.Burst < event.DefaultLimits.MaxBatch {
			return fmt.Errorf("tenant %s: burst %d must be >= max batch %d", t.ID, t.Burst, event.DefaultLimits.MaxBatch)
		}
	}
	if maxInFlight < int64(event.DefaultLimits.MaxBatch) || admitWait <= 0 || retryAfter <= 0 {
		return fmt.Errorf("MAX_INFLIGHT_EVENTS must be >= max batch; ADMIT_WAIT and RETRY_AFTER > 0")
	}
	authn := auth.New(tenants)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	hc := health.New(2 * time.Second)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", hc.Live)
	mux.HandleFunc("GET /readyz", hc.Ready)
	var pub api.Publisher = discardPublisher{log} // replaced by the Kafka producer in M4
	adm := admission.New(pub, maxInFlight, admitWait, retryAfter, nil)
	limited := ratelimit.New(adm, tenants, nil)
	mux.Handle("POST /v1/events", authn.Middleware(&api.Handler{
		Log: log, Pub: limited, Limits: event.DefaultLimits, Now: time.Now,
	}))

	return server.Run(ctx, log, mux, server.Options{
		Addr: addr, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
		DrainDelay: drainDelay, ShutdownTimeout: shutdownTimeout, OnDrain: hc.SetDraining,
	})
}

type discardPublisher struct{ log *slog.Logger }

func (d discardPublisher) Publish(_ context.Context, tid string, _ time.Time, evs []event.Event) error {
	d.log.Info("events accepted (discarded)", "tenant", tid, "count", len(evs))
	return nil
}
