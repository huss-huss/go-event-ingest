package main

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/huss-huss/go-event-ingest/internal/admission"
)

// ingestMetrics are the domain metrics behind the ingest SLOs and dashboards.
// The tenant label is bounded: tenants come from static config.
type ingestMetrics struct {
	events *prometheus.CounterVec
}

func newIngestMetrics(reg prometheus.Registerer) *ingestMetrics {
	m := &ingestMetrics{events: prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "ingest_events_total",
		Help: "Events by tenant and outcome (accepted, rejected, rate_limited, overloaded, cancelled, failed).",
	}, []string{"tenant", "outcome"})}
	reg.MustRegister(m.events)
	return m
}

func (m *ingestMetrics) observe(tenant, outcome string, n int) {
	m.events.WithLabelValues(tenant, outcome).Add(float64(n))
}

// admission exposes the backpressure queue depth and capacity as gauges.
func (m *ingestMetrics) admission(reg prometheus.Registerer, a *admission.Publisher) {
	reg.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "ingest_inflight_events", Help: "Events admitted and awaiting broker ack (queue depth).",
		}, func() float64 { return float64(a.InFlight()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "ingest_inflight_capacity", Help: "Maximum events in flight before 503.",
		}, func() float64 { return float64(a.Capacity()) }),
	)
}
