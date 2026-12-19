package producer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/api"
)

func TestMapErr(t *testing.T) {
	p := &Producer{cfg: Config{RetryAfter: time.Second}}
	tests := []struct {
		name     string
		err      error
		want503  bool
		canceled bool
	}{
		{"deadline", context.DeadlineExceeded, true, false},
		{"record timeout", kgo.ErrRecordTimeout, true, false},
		{"client closed", kgo.ErrClientClosed, true, false},
		{"buffer full", kgo.ErrMaxBuffered, true, false},
		{"unknown topic", fmt.Errorf("wrapped: %w", kerr.UnknownTopicOrPartition), true, false},
		{"retriable", kerr.NotLeaderForPartition, true, false},
		{"client cancel", context.Canceled, false, true},
		{"too large", kerr.MessageTooLarge, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := p.mapErr(tt.err)
			var oe *api.OverloadError
			if got := errors.As(err, &oe); got != tt.want503 {
				t.Fatalf("overload=%v, want %v (%v)", got, tt.want503, err)
			}
			if tt.canceled != errors.Is(err, context.Canceled) {
				t.Fatalf("cancel passthrough wrong: %v", err)
			}
		})
	}
}
