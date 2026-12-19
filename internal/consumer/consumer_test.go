package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/record"
)

// fakeStore rejects any batch containing a "bad" event permanently, and
// can fail transiently.
type fakeStore struct {
	transient bool
	inserted  []string
	calls     int
}

func (f *fakeStore) Insert(_ context.Context, recs []record.Record) error {
	f.calls++
	if f.transient {
		return errors.New("connection refused")
	}
	for _, r := range recs {
		if r.EventID[:3] == "bad" {
			return fmt.Errorf("type mismatch: %w", ErrPermanent)
		}
	}
	for _, r := range recs {
		f.inserted = append(f.inserted, r.EventID)
	}
	return nil
}

func newTest(store Store, budget time.Duration) *Consumer {
	return &Consumer{store: store, log: slog.New(slog.DiscardHandler),
		cfg: Config{DLQTopic: "dlq", AttemptTimeout: time.Second, MaxBackoff: 10 * time.Millisecond, RetryBudget: budget}}
}

func batch(ids ...string) ([]record.Record, []*kgo.Record) {
	rows := make([]record.Record, len(ids))
	src := make([]*kgo.Record, len(ids))
	for i, id := range ids {
		rows[i] = record.Record{EventID: id}
		src[i] = &kgo.Record{Topic: "events.v1", Offset: int64(i), Value: []byte(id)}
	}
	return rows, src
}

func TestWriteBisectsPermanentErrors(t *testing.T) {
	st := &fakeStore{}
	c := newTest(st, time.Second)
	rows, src := batch("ok1", "ok2", "bad3", "ok4", "ok5", "bad6", "ok7")
	dlq, err := c.write(context.Background(), time.Now().Add(time.Minute), rows, src)
	if err != nil {
		t.Fatal(err)
	}
	if len(dlq) != 2 || string(dlq[0].Value) != "bad3" || string(dlq[1].Value) != "bad6" {
		t.Fatalf("dlq = %v", dlq)
	}
	if len(st.inserted) != 5 {
		t.Fatalf("inserted %v, want the 5 good rows", st.inserted)
	}
	if dlq[0].Topic != "dlq" {
		t.Fatalf("dlq topic %q", dlq[0].Topic)
	}
}

func TestWriteTransientHitsBudget(t *testing.T) {
	st := &fakeStore{transient: true}
	c := newTest(st, 100*time.Millisecond)
	rows, src := batch("ok1")
	start := time.Now()
	_, err := c.write(context.Background(), time.Now().Add(c.cfg.RetryBudget), rows, src)
	if !errors.Is(err, errBudget) {
		t.Fatalf("want errBudget, got %v", err)
	}
	if d := time.Since(start); d > time.Second || st.calls < 2 {
		t.Fatalf("took %v with %d calls", d, st.calls)
	}
}

func TestRetryStopsOnCancel(t *testing.T) {
	c := newTest(&fakeStore{transient: true}, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := c.retry(ctx, time.Now().Add(time.Hour), "insert", func(context.Context) error { return errors.New("x") })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want Canceled, got %v", err)
	}
}

// A slow attempt near the deadline is cut to the time left, and later
// operations share the same deadline instead of starting a fresh budget.
func TestRetryAttemptCappedByBatchDeadline(t *testing.T) {
	c := newTest(&fakeStore{}, time.Hour)
	deadline := time.Now().Add(150 * time.Millisecond)
	start := time.Now()
	slow := func(actx context.Context) error { <-actx.Done(); return actx.Err() }
	if err := c.retry(context.Background(), deadline, "insert", slow); !errors.Is(err, errBudget) {
		t.Fatalf("want errBudget, got %v", err)
	}
	if err := c.retry(context.Background(), deadline, "commit", slow); !errors.Is(err, errBudget) {
		t.Fatalf("second op must not get a fresh budget, got %v", err)
	}
	if d := time.Since(start); d > 600*time.Millisecond {
		t.Fatalf("batch took %v, want about 150ms", d)
	}
}
