// Package consumer moves records from the event topic into a Store.
//
// Delivery is at-least-once: offsets are committed only after the batch is
// durably written (and poison records parked in the DLQ). A crash between
// insert and commit redelivers the batch; the store's dedup key makes that
// harmless (an event's identity is tenant_id + event_id + day of ts: clients
// must retry the identical event, which SDKs do by resending the same body).
//
// Failure handling:
//   - undecodable record                  -> DLQ
//   - permanent write error (ErrPermanent) -> bisect the batch, bad rows -> DLQ
//   - transient write error               -> retry with backoff for at most
//     RetryBudget, then rewind the partitions and poll again, so a long
//     ClickHouse outage never holds a rebalance past the group timeout.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/record"
)

// Store persists decoded records.
type Store interface {
	Insert(ctx context.Context, recs []record.Record) error
}

// Hooks receive observability signals; any may be nil.
type Hooks struct {
	Batch     func(records int, took time.Duration) // a batch was written and committed
	Poison    func(n int)                           // records sent to the DLQ
	WriteFail func(err error)                       // a write attempt failed (will retry)
	Written   func(rows []record.Record)            // rows committed (for end-to-end latency)
}

// Config holds consumer settings.
type Config struct {
	Brokers        []string
	Topic          string
	DLQTopic       string
	Group          string
	MaxBatch       int           // records per insert
	FetchMaxWait   time.Duration // how long a fetch waits to fill up (batching window)
	AttemptTimeout time.Duration // per write attempt
	MaxBackoff     time.Duration
	RetryBudget    time.Duration // whole batch (all retries + bisection); keep below the group rebalance timeout (60s)
}

// Consumer is a consumer-group member writing to a Store.
type Consumer struct {
	cl    *kgo.Client
	cfg   Config
	store Store
	log   *slog.Logger
	hooks Hooks
}

// New joins the consumer group. Rebalances are blocked while a batch is in
// flight (BlockRebalanceOnPoll) so a partition is never handed to another
// member between our insert and our commit.
func New(cfg Config, store Store, log *slog.Logger, hooks Hooks, opts ...kgo.Opt) (*Consumer, error) {
	if len(cfg.Brokers) == 0 || cfg.Topic == "" || cfg.DLQTopic == "" || cfg.Group == "" || cfg.MaxBatch <= 0 {
		return nil, errors.New("consumer: brokers, topics, group and max batch are required")
	}
	if cfg.AttemptTimeout <= 0 {
		cfg.AttemptTimeout = 30 * time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 10 * time.Second
	}
	if cfg.RetryBudget <= 0 {
		cfg.RetryBudget = 40 * time.Second
	}
	if cfg.AttemptTimeout >= cfg.RetryBudget {
		return nil, errors.New("consumer: attempt timeout must be below retry budget")
	}
	base := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxWait(cfg.FetchMaxWait),
		// Bound fetch memory: under a big backlog franz-go otherwise buffers
		// up to 50 MiB per fetch across concurrent fetches (OOM-killed a 256 MiB
		// sink in the load test). ~8 MiB x 2 fetches keeps it flat.
		kgo.FetchMaxBytes(8 << 20),
		kgo.FetchMaxPartitionBytes(1 << 20),
		kgo.MaxConcurrentFetches(2),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.RebalanceTimeout(60 * time.Second),
		// DLQ writes go through the same client.
		kgo.RequiredAcks(kgo.AllISRAcks()),
	}
	cl, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("consumer: %w", err)
	}
	return &Consumer{cl: cl, cfg: cfg, store: store, log: log, hooks: hooks}, nil
}

// Client exposes the kafka client (for lag metrics and readiness).
func (c *Consumer) Client() *kgo.Client { return c.cl }

// ErrPermanent marks a Store error that retrying cannot fix (bad data).
var ErrPermanent = errors.New("permanent write error")

// errBudget means transient retries ran out of time for this batch.
var errBudget = errors.New("retry budget exhausted")

// Run consumes until ctx is cancelled. An in-flight write attempt is allowed
// to finish; anything uncommitted is redelivered after restart.
func (c *Consumer) Run(ctx context.Context) error {
	defer func() {
		// Close leaves the group, which is a rebalance: it would block forever
		// behind BlockRebalanceOnPoll unless we allow it first.
		c.cl.AllowRebalance()
		c.cl.Close()
	}()
	for {
		fs := c.cl.PollRecords(ctx, c.cfg.MaxBatch)
		if fs.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fs.EachError(func(t string, p int32, err error) {
			c.log.Warn("fetch error", "topic", t, "partition", p, "err", err)
		})
		if recs := fs.Records(); len(recs) > 0 {
			err := c.process(ctx, recs)
			switch {
			case err == nil:
			case ctx.Err() != nil:
				return nil // shutting down: batch will be redelivered
			case errors.Is(err, errBudget):
				// Give the batch back: rewind so the next poll (or the new
				// owner after a rebalance) sees it again.
				c.rewind(recs)
				c.log.Warn("batch not written within retry budget; rewound", "records", len(recs), "err", err)
			default:
				return err
			}
		}
		c.cl.AllowRebalance()
	}
}

func (c *Consumer) process(ctx context.Context, recs []*kgo.Record) error {
	start := time.Now()
	deadline := start.Add(c.cfg.RetryBudget) // one budget for the whole batch: insert, bisection, DLQ, commit
	good := make([]record.Record, 0, len(recs))
	src := make([]*kgo.Record, 0, len(recs)) // src[i] produced good[i]
	var poison []*kgo.Record
	for _, kr := range recs {
		r, err := record.Decode(kr.Value)
		if err != nil {
			poison = append(poison, dlqRecord(c.cfg.DLQTopic, kr, err))
			continue
		}
		good = append(good, r)
		src = append(src, kr)
	}

	rejected, err := c.write(ctx, deadline, good, src)
	if err != nil {
		return err
	}
	poison = append(poison, rejected...)
	if len(poison) > 0 {
		if err := c.retry(ctx, deadline, "dlq", func(actx context.Context) error {
			return c.cl.ProduceSync(actx, poison...).FirstErr()
		}); err != nil {
			return err
		}
		c.log.Warn("poison records sent to DLQ", "count", len(poison))
		if c.hooks.Poison != nil {
			c.hooks.Poison(len(poison))
		}
	}
	if err := c.retry(ctx, deadline, "commit", func(actx context.Context) error {
		return c.cl.CommitRecords(actx, recs...)
	}); err != nil {
		return err
	}
	if c.hooks.Batch != nil {
		c.hooks.Batch(len(recs), time.Since(start))
	}
	if c.hooks.Written != nil {
		c.hooks.Written(good)
	}
	return nil
}

// write inserts rows; on a permanent error it bisects to isolate the bad
// rows (O(k log n) inserts for k bad rows) and returns them as DLQ records.
func (c *Consumer) write(ctx context.Context, deadline time.Time, rows []record.Record, src []*kgo.Record) ([]*kgo.Record, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	var perm error
	err := c.retry(ctx, deadline, "insert", func(actx context.Context) error {
		err := c.store.Insert(actx, rows)
		if errors.Is(err, ErrPermanent) {
			perm = err
			return nil // stop retrying; handled below
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	if perm == nil {
		return nil, nil
	}
	if len(rows) == 1 {
		return []*kgo.Record{dlqRecord(c.cfg.DLQTopic, src[0], perm)}, nil
	}
	mid := len(rows) / 2
	left, err := c.write(ctx, deadline, rows[:mid], src[:mid])
	if err != nil {
		return nil, err
	}
	right, err := c.write(ctx, deadline, rows[mid:], src[mid:])
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}

// rewind seeks each partition back to the first offset of recs.
func (c *Consumer) rewind(recs []*kgo.Record) {
	first := map[string]map[int32]kgo.EpochOffset{}
	for _, r := range recs {
		ps := first[r.Topic]
		if ps == nil {
			ps = map[int32]kgo.EpochOffset{}
			first[r.Topic] = ps
		}
		if eo, ok := ps[r.Partition]; !ok || r.Offset < eo.Offset {
			ps[r.Partition] = kgo.EpochOffset{Epoch: -1, Offset: r.Offset}
		}
	}
	c.cl.SetOffsets(first)
}

// retry runs fn with exponential backoff until it succeeds, ctx is done or
// batch deadline passes (errBudget). Each attempt gets its own timeout detached
// from ctx, so shutdown lets the current attempt finish instead of aborting a
// half-sent insert.
func (c *Consumer) retry(ctx context.Context, deadline time.Time, what string, fn func(context.Context) error) error {
	backoff := min(200*time.Millisecond, c.cfg.MaxBackoff)
	for attempt := 1; ; attempt++ {
		left := time.Until(deadline)
		if left <= 0 {
			return fmt.Errorf("%s: %w", what, errBudget)
		}
		// Each attempt is capped by what is left of the batch budget, so the
		// whole batch stays under the group's rebalance timeout.
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(c.cfg.AttemptTimeout, left))
		err := fn(actx)
		cancel()
		if err == nil {
			return nil
		}
		if c.hooks.WriteFail != nil {
			c.hooks.WriteFail(err)
		}
		if time.Now().Add(backoff).After(deadline) {
			return fmt.Errorf("%s: %w: %w", what, errBudget, err)
		}
		c.log.Warn("write failed, retrying", "op", what, "attempt", attempt, "backoff", backoff, "err", err)
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", what, ctx.Err())
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, c.cfg.MaxBackoff)
	}
}

func dlqRecord(topic string, kr *kgo.Record, cause error) *kgo.Record {
	h := append([]kgo.RecordHeader{}, kr.Headers...)
	h = append(h,
		kgo.RecordHeader{Key: "dlq.error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "dlq.source_topic", Value: []byte(kr.Topic)},
		kgo.RecordHeader{Key: "dlq.source_partition", Value: []byte(strconv.Itoa(int(kr.Partition)))},
		kgo.RecordHeader{Key: "dlq.source_offset", Value: []byte(strconv.FormatInt(kr.Offset, 10))},
	)
	return &kgo.Record{Topic: topic, Key: kr.Key, Value: kr.Value, Headers: h}
}
