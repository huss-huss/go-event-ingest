// Command topics creates the event topics if they do not exist (idempotent).
// It runs as a Helm pre-install/upgrade hook and uses the same Kafka auth as
// the services, so it works against local Redpanda and MSK with IAM alike.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/config"
	"github.com/huss-huss/go-event-ingest/internal/kafkaauth"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

type topic struct {
	name       string
	partitions int32
	retention  time.Duration
}

func run(log *slog.Logger) error {
	env := config.FromOS()
	brokers := strings.Split(env.String("KAFKA_BROKERS", "localhost:19092"), ",")
	mech := env.String("KAFKA_SASL_MECHANISM", "none")
	rfN := env.Int("REPLICATION_FACTOR", 3)
	partsN := env.Int("EVENTS_PARTITIONS", 12)
	if rfN < 1 || rfN > 5 || partsN < 1 || partsN > 1000 {
		return fmt.Errorf("REPLICATION_FACTOR must be 1-5 and EVENTS_PARTITIONS 1-1000")
	}
	rf := int16(rfN) //nolint:gosec // bounded above
	topics := []topic{
		{env.String("EVENTS_TOPIC", "events.v1"), int32(partsN), 7 * 24 * time.Hour}, //nolint:gosec // bounded above
		{env.String("DLQ_TOPIC", "events.dlq.v1"), 3, 14 * 24 * time.Hour},
	}
	if err := env.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	authOpts, err := kafkaauth.Opts(ctx, mech)
	if err != nil {
		return err
	}
	cl, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(brokers...)}, authOpts...)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	for _, t := range topics {
		ret := strconv.FormatInt(t.retention.Milliseconds(), 10)
		res, err := adm.CreateTopic(ctx, t.partitions, rf, map[string]*string{"retention.ms": &ret}, t.name)
		if err == nil {
			err = res.Err
		}
		switch {
		case err == nil:
			log.Info("topic created", "topic", t.name, "partitions", t.partitions, "rf", rf)
		case errors.Is(err, kerr.TopicAlreadyExists):
			log.Info("topic exists", "topic", t.name)
		default:
			return fmt.Errorf("create %s: %w", t.name, err)
		}
	}
	return nil
}
