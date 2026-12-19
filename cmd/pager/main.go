// Command pager is a local PagerDuty stand-in that receives Alertmanager
// webhooks (see internal/pager).
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/pager"
	"github.com/huss-huss/go-event-ingest/internal/server"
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
	addr := env.String("HTTP_ADDR", ":8090")
	tokenFile := env.String("PAGER_TOKEN_FILE", "/etc/pager/token")
	if err := env.Err(); err != nil {
		return err
	}
	b, err := os.ReadFile(tokenFile) //nolint:gosec // path comes from operator config
	if err != nil {
		return fmt.Errorf("pager token: %w", err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return errors.New("pager token file is empty")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	s := &pager.Server{Log: log, Token: token, Max: 200}
	return server.Run(ctx, log, s.Handler(), server.Options{Addr: addr, ReadTimeout: 5 * time.Second,
		WriteTimeout: 5 * time.Second, ShutdownTimeout: 5 * time.Second})
}
