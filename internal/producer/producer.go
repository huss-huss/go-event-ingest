// Package producer publishes validated events to Redpanda/Kafka with franz-go.
//
// Durability contract: Publish returns nil only after every record is
// acknowledged by all in-sync replicas (acks=all), so a 202 from the API
// means the events are durably in the stream. Idempotent production (on by
// default in franz-go with acks=all) stops broker-side duplicates on producer
// retries; client retries after a timeout can still duplicate, which the sink
// deduplicates by (tenant_id, event_id).
package producer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/api"
	"github.com/huss-huss/go-event-ingest/internal/event"
	"github.com/huss-huss/go-event-ingest/internal/record"
)

// Config holds producer settings.
type Config struct {
	Brokers        []string
	Topic          string
	Linger         time.Duration // batching window; small values trade throughput for latency
	PublishTimeout time.Duration // max time a request waits for acks
	MaxBuffered    int           // records buffered client-side (must exceed admission capacity)
	MaxBufferedMB  int           // bytes buffered client-side: the hard memory bound, incl. records
	//                              abandoned by timed-out requests (admission no longer counts those)
	RetryAfter time.Duration // Retry-After sent when the broker is unavailable
}

// Producer implements api.Publisher.
type Producer struct {
	cl  *kgo.Client
	cfg Config
}

// New creates a producer client. It does not block on broker availability.
func New(cfg Config, opts ...kgo.Opt) (*Producer, error) {
	if len(cfg.Brokers) == 0 || cfg.Topic == "" || cfg.PublishTimeout < time.Second ||
		cfg.MaxBuffered <= 0 || cfg.MaxBufferedMB <= 0 {
		return nil, errors.New("producer: brokers and topic are required; publish timeout >= 1s; buffer limits > 0")
	}
	base := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DefaultProduceTopic(cfg.Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(cfg.Linger),
		kgo.ProducerBatchCompression(kgo.ZstdCompression(), kgo.Lz4Compression(), kgo.NoCompression()),
		kgo.MaxBufferedRecords(cfg.MaxBuffered),
		kgo.MaxBufferedBytes(cfg.MaxBufferedMB << 20),
		kgo.RecordDeliveryTimeout(cfg.PublishTimeout),
		kgo.ProduceRequestTimeout(cfg.PublishTimeout),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("producer: %w", err)
	}
	return &Producer{cl: cl, cfg: cfg}, nil
}

// Publish writes events and waits until all are acknowledged or one fails.
// A partial failure fails the whole call; the client retries the batch and
// the sink dedups any events that did land.
func (p *Producer) Publish(ctx context.Context, tid string, at time.Time, events []event.Event) error {
	ctx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()
	recs := make([]*kgo.Record, len(events))
	for i := range events {
		r := record.FromEvent(tid, at, &events[i])
		v, err := json.Marshal(&r)
		if err != nil {
			return fmt.Errorf("producer: marshal: %w", err)
		}
		recs[i] = &kgo.Record{Key: r.Key(), Value: v, Timestamp: at, Headers: []kgo.RecordHeader{
			{Key: "schema", Value: []byte(record.Schema)},
			{Key: "tenant", Value: []byte(tid)},
		}}
	}
	// Async produce + select on ctx, not ProduceSync: with a broker that was
	// up and then vanished, franz-go keeps buffered records retrying and
	// ProduceSync does not return on ctx expiry, which would hang requests.
	// Records still buffered after a timeout may land later; the client's
	// retry then duplicates them and the sink dedups. TryProduce, not Produce:
	// with a detached ctx, Produce would block forever on a full buffer (found
	// in the broker drill: requests hung 10s). TryProduce fails at once with
	// ErrMaxBuffered, which becomes 503 + Retry-After.
	// Trade-off (deliberate): MaxBuffered is 2x the admission capacity and the
	// byte cap (64 MiB) holds 20k events of up to ~3 KB, so in normal operation
	// neither fills; ErrMaxBuffered is the byte backstop for unusually large
	// events or for records abandoned by timed-out requests during an
	// outage. Then failing fast (503) is right,
	// and any records of a half-buffered batch that still land are deduped
	// when the client retries.
	errc := make(chan error, len(recs))
	for _, r := range recs {
		// Detached ctx: franz-go fails a whole partition batch when its first
		// record's ctx is cancelled, so one client hanging up must not fail
		// other tenants' records. Expiry is RecordDeliveryTimeout's job.
		p.cl.TryProduce(context.WithoutCancel(ctx), r, func(_ *kgo.Record, err error) { errc <- err })
	}
	for range recs {
		select {
		case err := <-errc:
			if err != nil {
				return p.mapErr(err)
			}
		case <-ctx.Done():
			return p.mapErr(ctx.Err())
		}
	}
	return nil
}

func (p *Producer) mapErr(err error) error {
	// Anything transient on the broker side means "slow or down": tell the
	// client to back off (503 + Retry-After). A client cancel is returned as
	// is. Only non-retriable broker errors (e.g. MessageTooLarge) become 500.
	if errors.Is(err, context.Canceled) {
		return err
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, kgo.ErrRecordTimeout) ||
		errors.Is(err, kgo.ErrRecordRetries) || errors.Is(err, kgo.ErrClientClosed) || errors.Is(err, kgo.ErrMaxBuffered) ||
		errors.Is(err, kerr.UnknownTopicOrPartition) || kerr.IsRetriable(err) {
		return &api.OverloadError{Status: 503, RetryAfter: p.cfg.RetryAfter, Msg: "event stream unavailable, retry later"}
	}
	return fmt.Errorf("producer: %w", err)
}

// Ping checks broker connectivity (readiness).
func (p *Producer) Ping(ctx context.Context) error { return p.cl.Ping(ctx) }

// Close flushes buffered records (bounded by ctx) and closes the client.
func (p *Producer) Close(ctx context.Context) error {
	err := p.cl.Flush(ctx)
	p.cl.Close()
	return err
}
