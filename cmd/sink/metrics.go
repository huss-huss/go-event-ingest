package main

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/huss-huss/go-event-ingest/internal/consumer"
	"github.com/huss-huss/go-event-ingest/internal/record"
)

type sinkMetrics struct {
	batchRecords prometheus.Histogram
	batchSeconds prometheus.Histogram
	written      prometheus.Counter
	dlq          prometheus.Counter
	writeFails   prometheus.Counter
	e2e          prometheus.Histogram
	lag          *prometheus.GaugeVec
	lastWrite    prometheus.Gauge
}

func newSinkMetrics(reg prometheus.Registerer) *sinkMetrics {
	m := &sinkMetrics{
		batchRecords: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "sink_batch_records",
			Help: "Records per committed batch.", Buckets: prometheus.ExponentialBuckets(1, 4, 9)}),
		batchSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "sink_batch_duration_seconds",
			Help: "Time to write and commit a batch.", Buckets: prometheus.DefBuckets}),
		written:    prometheus.NewCounter(prometheus.CounterOpts{Name: "sink_records_total", Help: "Records committed (incl. DLQ)."}),
		dlq:        prometheus.NewCounter(prometheus.CounterOpts{Name: "sink_dlq_records_total", Help: "Records sent to the DLQ."}),
		writeFails: prometheus.NewCounter(prometheus.CounterOpts{Name: "sink_write_failures_total", Help: "Failed write attempts (retried)."}),
		// Freshness SLI: received by the API -> committed in ClickHouse.
		e2e: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "sink_event_freshness_seconds",
			Help:    "Seconds from API receipt to ClickHouse commit, per event.",
			Buckets: []float64{.25, .5, 1, 2, 5, 10, 30, 60, 120, 300, 600}}),
		lag: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "sink_consumer_lag_records",
			Help: "Records not yet committed by the consumer group, per partition."}, []string{"partition"}),
		lastWrite: prometheus.NewGauge(prometheus.GaugeOpts{Name: "sink_last_commit_timestamp_seconds",
			Help: "Unix time of the last committed batch."}),
	}
	reg.MustRegister(m.batchRecords, m.batchSeconds, m.written, m.dlq, m.writeFails, m.e2e, m.lag, m.lastWrite)
	return m
}

func (m *sinkMetrics) hooks() consumer.Hooks {
	return consumer.Hooks{
		Batch: func(n int, took time.Duration) {
			m.batchRecords.Observe(float64(n))
			m.batchSeconds.Observe(took.Seconds())
			m.written.Add(float64(n))
			m.lastWrite.SetToCurrentTime()
		},
		Poison:    func(n int) { m.dlq.Add(float64(n)) },
		WriteFail: func(error) { m.writeFails.Inc() },
		Written: func(rows []record.Record) {
			now := time.Now()
			for i := range rows {
				m.e2e.Observe(now.Sub(rows[i].ReceivedAt).Seconds())
			}
		},
	}
}

// pollLag publishes consumer lag every interval until ctx ends. Every
// replica exports the whole group's lag (so it survives any one pod dying);
// queries must aggregate with max by (partition), never sum across pods. Lag is
// measured by the group's committed offsets vs the log end, so it keeps
// growing (and alerting) even when this process is stuck.
func (m *sinkMetrics) pollLag(ctx context.Context, cl *kgo.Client, group, topic string, every time.Duration, log *slog.Logger) {
	adm := kadm.NewClient(cl)
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		lctx, cancel := context.WithTimeout(ctx, every)
		lags, err := adm.Lag(lctx, group)
		cancel()
		if err != nil {
			log.Warn("lag poll failed", "err", err)
		} else if gl, ok := lags[group]; ok && gl.FetchErr == nil {
			for _, ps := range gl.Lag[topic] {
				if ps.Err == nil {
					m.lag.WithLabelValues(strconv.Itoa(int(ps.Partition))).Set(float64(ps.Lag))
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
