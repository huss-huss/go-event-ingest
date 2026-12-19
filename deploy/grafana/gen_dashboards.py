#!/usr/bin/env python3
"""Dashboards as code: generates deploy/grafana/dashboards/*.json.

Run `make dashboards` after editing. Panels are plain PromQL so they work
the same in compose (Prometheus) and on Kubernetes.
"""
import json, pathlib

OUT = pathlib.Path(__file__).parent / "dashboards"

def ts(title, exprs, unit="short", x=0, y=0, w=12, h=8, stack=False):
    return {
        "type": "timeseries", "title": title, "datasource": {"type": "prometheus", "uid": "prom"},
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {"defaults": {"unit": unit, "custom": {"stacking": {"mode": "normal" if stack else "none"}}},
                        "overrides": []},
        "targets": [{"refId": chr(65 + i), "expr": e, "legendFormat": l} for i, (e, l) in enumerate(exprs)],
    }

def stat(title, expr, unit, x, y, w=6, h=4, thresholds=None):
    steps = [{"color": "green", "value": None}] + [{"color": c, "value": v} for v, c in (thresholds or [])]
    return {
        "type": "stat", "title": title, "datasource": {"type": "prometheus", "uid": "prom"},
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "fieldConfig": {"defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background"},
        "targets": [{"refId": "A", "expr": expr}],
    }

# Every sink replica exports the whole group's lag: always max by (partition)
# before summing, or N replicas show N x the real lag.
R = 'route="POST /v1/events"'
overview = {
    "uid": "ingest-overview", "title": "Ingest overview", "schemaVersion": 39, "refresh": "10s",
    "time": {"from": "now-30m", "to": "now"}, "tags": ["go-event-ingest"],
    "panels": [
        stat("Accepted events/s", 'sum(rate(ingest_events_total{outcome="accepted"}[1m]))', "short", 0, 0),
        stat("p99 ingest latency", f'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{R}}}[5m])))', "s", 6, 0,
             thresholds=[(0.25, "orange"), (0.5, "red")]),
        stat("Consumer lag (records)", "sum(max by (partition) (sink_consumer_lag_records))", "short", 12, 0,
             thresholds=[(10000, "orange"), (100000, "red")]),
        stat("Freshness p99", "histogram_quantile(0.99, sum by (le) (rate(sink_event_freshness_seconds_bucket[5m])))", "s", 18, 0,
             thresholds=[(30, "orange"), (60, "red")]),
        ts("Events/s by outcome", [('sum by (outcome) (rate(ingest_events_total[1m]))', "{{outcome}}")], "short", 0, 4, stack=True),
        ts("HTTP status codes (ingest)", [(f'sum by (code) (rate(http_requests_total{{{R}}}[1m]))', "{{code}}")], "reqps", 12, 4, stack=True),
        ts("Ingest latency", [
            (f'histogram_quantile(0.50, sum by (le) (rate(http_request_duration_seconds_bucket{{{R}}}[5m])))', "p50"),
            (f'histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{{{R}}}[5m])))', "p99")], "s", 0, 12),
        ts("Backpressure: in-flight vs capacity", [
            ("sum(ingest_inflight_events)", "in flight"), ("max(ingest_inflight_capacity)", "capacity")], "short", 12, 12),
        ts("Rate-limited events/s by tenant", [('sum by (tenant) (rate(ingest_events_total{outcome="rate_limited"}[1m]))', "{{tenant}}")], "short", 0, 20),
        ts("Consumer lag by partition", [("max by (partition) (sink_consumer_lag_records)", "p{{partition}}")], "short", 12, 20),
        ts("Sink throughput & DLQ", [
            ("sum(rate(sink_records_total[1m]))", "records/s"), ("sum(rate(sink_dlq_records_total[1m]))", "dlq/s"),
            ("sum(rate(sink_write_failures_total[1m]))", "write failures/s")], "short", 0, 28),
        ts("Freshness (receipt -> ClickHouse)", [
            ("histogram_quantile(0.50, sum by (le) (rate(sink_event_freshness_seconds_bucket[5m])))", "p50"),
            ("histogram_quantile(0.99, sum by (le) (rate(sink_event_freshness_seconds_bucket[5m])))", "p99")], "s", 12, 28),
        ts("Producer buffered records", [("sum(kafka_buffered_produce_records_total)", "buffered")], "short", 0, 36),
        ts("Go heap in use", [('sum by (job) (go_memstats_heap_inuse_bytes)', "{{job}}")], "bytes", 12, 36),
    ],
}

OUT.mkdir(exist_ok=True)
(OUT / "ingest-overview.json").write_text(json.dumps(overview, indent=2) + "\n")
print("wrote", OUT / "ingest-overview.json")
