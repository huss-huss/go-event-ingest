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

	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/health"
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
	if err := env.Err(); err != nil {
		return err
	}
	if drainDelay < 0 || shutdownTimeout <= 0 {
		return fmt.Errorf("DRAIN_DELAY must be >= 0 and SHUTDOWN_TIMEOUT > 0")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	hc := health.New(2 * time.Second)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", hc.Live)
	mux.HandleFunc("GET /readyz", hc.Ready)

	return server.Run(ctx, log, mux, server.Options{
		Addr: addr, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second,
		DrainDelay: drainDelay, ShutdownTimeout: shutdownTimeout, OnDrain: hc.SetDraining,
	})
}
