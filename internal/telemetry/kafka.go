package telemetry

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"
	"github.com/twmb/franz-go/plugin/kprom"
	"go.opentelemetry.io/otel/trace"
)

// KafkaHooks returns a franz-go option adding client metrics (kafka_*) and
// trace propagation through record headers (W3C traceparent), so a trace
// started by an HTTP request continues in the sink.
func KafkaHooks(reg *prometheus.Registry, tp trace.TracerProvider) kgo.Opt {
	hooks := []kgo.Hook{kprom.NewMetrics("kafka", kprom.Registerer(reg), kprom.Gatherer(reg))}
	hooks = append(hooks, kotel.NewKotel(kotel.WithTracer(kotel.NewTracer(kotel.TracerProvider(tp)))).Hooks()...)
	return kgo.WithHooks(hooks...)
}
