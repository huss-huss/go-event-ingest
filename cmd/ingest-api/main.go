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
	"strings"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"golang.org/x/sync/errgroup"

	"github.com/huss-huss/go-event-ingest/internal/admission"
	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/auth"
	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/event"
	"github.com/huss-huss/go-event-ingest/internal/health"
	"github.com/huss-huss/go-event-ingest/internal/kafkaauth"
	"github.com/huss-huss/go-event-ingest/internal/producer"
	"github.com/huss-huss/go-event-ingest/internal/ratelimit"
	"github.com/huss-huss/go-event-ingest/internal/server"
	"github.com/huss-huss/go-event-ingest/internal/telemetry"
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
	maxInFlight := int64(env.Int("MAX_INFLIGHT_EVENTS", 20_000))
	maxRequests := env.Int("MAX_INFLIGHT_REQUESTS", 32) // bodies being read/decoded at once (~4 MiB each worst case)
	admitWait := env.Duration("ADMIT_WAIT", 100*time.Millisecond)
	retryAfter := env.Duration("RETRY_AFTER", 2*time.Second)
	brokers := env.String("KAFKA_BROKERS", "localhost:19092")
	topic := env.String("EVENTS_TOPIC", "events.v1")
	linger := env.Duration("PRODUCER_LINGER", 5*time.Millisecond)
	publishTimeout := env.Duration("PUBLISH_TIMEOUT", 5*time.Second)
	bufferedMB := env.Int("PRODUCER_MAX_BUFFERED_MB", 64) // keep well under the container memory limit
	metricsAddr := env.String("METRICS_ADDR", ":9100")
	saslMech := env.String("KAFKA_SASL_MECHANISM", "none") // aws-msk-iam on AWS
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
	if maxInFlight < int64(event.DefaultLimits.MaxBatch) || maxRequests < 1 || admitWait <= 0 || retryAfter <= 0 {
		return fmt.Errorf("MAX_INFLIGHT_EVENTS must be >= max batch, MAX_INFLIGHT_REQUESTS >= 1; ADMIT_WAIT and RETRY_AFTER > 0")
	}
	authn := auth.New(tenants)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tp, stopTracing, err := telemetry.Tracing(ctx, "ingest-api")
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() { _ = stopTracing(context.WithoutCancel(ctx)) }()
	reg := telemetry.NewRegistry()
	httpm := telemetry.NewHTTPMetrics(reg)
	m := newIngestMetrics(reg)

	hc := health.New(2 * time.Second)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", hc.Live)
	mux.HandleFunc("GET /readyz", hc.Ready)
	authOpts, err := kafkaauth.Opts(ctx, saslMech)
	if err != nil {
		return err
	}
	prod, err := producer.New(producer.Config{
		Brokers: strings.Split(brokers, ","), Topic: topic, Linger: linger,
		PublishTimeout: publishTimeout, MaxBuffered: int(maxInFlight) * 2, MaxBufferedMB: bufferedMB, RetryAfter: retryAfter,
	}, append(authOpts, telemetry.KafkaHooks(reg, tp))...)
	if err != nil {
		return err
	}
	defer func() {
		// Runs after the HTTP server has drained: flush anything still buffered.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := prod.Close(fctx); err != nil {
			log.Error("producer flush on shutdown", "err", err)
		}
	}()
	hc.Add("kafka", health.UntilFirstSuccess(prod.Ping))

	adm := admission.New(prod, maxInFlight, admitWait, retryAfter, nil)
	m.admission(reg, adm)
	limited := ratelimit.New(adm, tenants, nil)
	mux.Handle("POST /v1/events", authn.Middleware(api.Gate(&api.Handler{
		Log: log, Pub: limited, Limits: event.DefaultLimits, Now: time.Now, Observe: m.observe,
	}, maxRequests, admitWait, retryAfter)))
	handler := otelhttp.NewHandler(httpm.Wrap(mux), "ingest-api",
		otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path == "/v1/events" }),
		otelhttp.WithTracerProvider(tp))

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return server.Run(gctx, log, handler, server.Options{
			Addr: addr, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
			DrainDelay: drainDelay, ShutdownTimeout: shutdownTimeout, OnDrain: hc.SetDraining,
		})
	})
	g.Go(func() error {
		// Metrics stay up until the main server has drained (scrapes see the drain).
		return server.Run(gctx, log, telemetry.AdminMux(reg), server.Options{
			Addr: metricsAddr, ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second,
			DrainDelay: drainDelay, ShutdownTimeout: 5 * time.Second,
		})
	})
	return g.Wait()
}
