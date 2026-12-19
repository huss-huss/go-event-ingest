// Command sink consumes events from the stream and writes them to ClickHouse.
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

	"github.com/huss-huss/go-event-ingest/internal/chsink"
	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/consumer"
	"github.com/huss-huss/go-event-ingest/internal/health"
	"github.com/huss-huss/go-event-ingest/internal/kafkaauth"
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
	addr := env.String("HTTP_ADDR", ":8081")
	brokers := env.String("KAFKA_BROKERS", "localhost:19092")
	saslMech := env.String("KAFKA_SASL_MECHANISM", "none") // aws-msk-iam on AWS
	ccfg := consumer.Config{
		Brokers:        strings.Split(brokers, ","),
		Topic:          env.String("EVENTS_TOPIC", "events.v1"),
		DLQTopic:       env.String("DLQ_TOPIC", "events.dlq.v1"),
		Group:          env.String("CONSUMER_GROUP", "sink-clickhouse"),
		MaxBatch:       env.Int("SINK_MAX_BATCH", 10_000),
		FetchMaxWait:   env.Duration("SINK_FETCH_MAX_WAIT", time.Second),
		AttemptTimeout: env.Duration("SINK_ATTEMPT_TIMEOUT", 15*time.Second),
		MaxBackoff:     env.Duration("SINK_MAX_BACKOFF", 10*time.Second),
		RetryBudget:    env.Duration("SINK_RETRY_BUDGET", 40*time.Second),
	}
	chcfg := chsink.Config{
		Addr:     strings.Split(env.String("CLICKHOUSE_ADDR", "localhost:9000"), ","),
		Database: env.String("CLICKHOUSE_DB", "events"),
		Username: env.String("CLICKHOUSE_USER", "default"),
		Password: env.String("CLICKHOUSE_PASSWORD", ""),
	}
	if err := env.Err(); err != nil {
		return err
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
	if err := store.Migrate(ctx); err != nil {
		return err
	}

	tp, stopTracing, err := telemetry.Tracing(ctx, "sink")
	if err != nil {
		return fmt.Errorf("tracing: %w", err)
	}
	defer func() { _ = stopTracing(context.WithoutCancel(ctx)) }()
	reg := telemetry.NewRegistry()
	m := newSinkMetrics(reg)

	authOpts, err := kafkaauth.Opts(ctx, saslMech)
	if err != nil {
		return err
	}
	c, err := consumer.New(ccfg, store, log, m.hooks(), append(authOpts, telemetry.KafkaHooks(reg, tp))...)
	if err != nil {
		return err
	}

	// Readiness: the sink serves no traffic, so readiness = "can make progress".
	hc := health.New(2 * time.Second)
	hc.Add("clickhouse", store.Ping)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", hc.Live)
	mux.HandleFunc("GET /readyz", hc.Ready)
	mux.Handle("GET /metrics", telemetry.MetricsHandler(reg)) // sink has no public traffic: one port

	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return c.Run(gctx) })
	g.Go(func() error {
		m.pollLag(gctx, c.Client(), ccfg.Group, ccfg.Topic, 10*time.Second, log)
		return nil
	})
	g.Go(func() error {
		return server.Run(gctx, log, mux, server.Options{Addr: addr, ReadTimeout: 5 * time.Second,
			WriteTimeout: 5 * time.Second, ShutdownTimeout: 5 * time.Second, OnDrain: hc.SetDraining})
	})
	return g.Wait()
}
