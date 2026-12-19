// Package server runs an HTTP server with a Kubernetes-friendly shutdown:
// on SIGTERM it first fails readiness, waits for load balancers to notice,
// then stops accepting connections and lets in-flight requests finish.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// Options controls timeouts for Run.
type Options struct {
	Addr            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	DrainDelay      time.Duration // time between failing readiness and closing the listener
	ShutdownTimeout time.Duration // max time to finish in-flight requests
	OnDrain         func()        // called first on shutdown (e.g. health.SetDraining)
}

// DefaultShutdownTimeout applies when Options.ShutdownTimeout is not positive.
const DefaultShutdownTimeout = 20 * time.Second

// Run serves h until ctx is cancelled, then shuts down gracefully.
// It returns nil after a clean shutdown.
func Run(ctx context.Context, log *slog.Logger, h http.Handler, o Options) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", o.Addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", o.Addr, err)
	}
	return Serve(ctx, log, ln, h, o)
}

// Serve is Run on an existing listener (used by tests).
func Serve(ctx context.Context, log *slog.Logger, ln net.Listener, h http.Handler, o Options) error {
	if o.ShutdownTimeout <= 0 {
		o.ShutdownTimeout = DefaultShutdownTimeout
	}
	if o.DrainDelay < 0 {
		o.DrainDelay = 0
	}
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       o.ReadTimeout,
		WriteTimeout:      o.WriteTimeout,
		IdleTimeout:       o.IdleTimeout,
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	errc := make(chan error, 1)
	go func() {
		log.Info("http server listening", "addr", ln.Addr().String())
		errc <- srv.Serve(ln)
	}()

	select {
	case err := <-errc:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutdown: draining", "drain_delay", o.DrainDelay)
	if o.OnDrain != nil {
		o.OnDrain()
	}
	time.Sleep(o.DrainDelay)

	// The parent ctx is already cancelled, so shutdown gets its own deadline.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), o.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		_ = srv.Close()
		return fmt.Errorf("http shutdown: %w", err)
	}
	if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http server: %w", err)
	}
	log.Info("shutdown: http server stopped")
	return nil
}
