# 6. Alert on SLO burn rate, route like PagerDuty

**Status:** accepted

**Decision.** Three user-facing SLOs over 30 days:
- availability: 99.9% non-5xx
- latency: 99% under 250 ms
- freshness: 99% of events queryable within 60 s

Alerting is multi-window, multi-burn-rate (Google SRE Workbook). Pages at 14.4x (1h and 5m) and 6x (6h
and 30m); tickets at 3x and 1x. A handful of symptom alerts (lag, stalled sink, DLQ, saturation, target
down). Alertmanager routes `severity=page` and `severity=ticket` to separate receivers. Every alert has a
runbook. The rules are generated from code and unit-tested with promtool.

**Consequences.** Pages mean users are affected, and they resolve within minutes of recovery (the short
window). 503 backpressure counts against availability: it's our capacity, not the client's fault. 429
does not. The local `pager` service stands in for PagerDuty; in production you swap in
`pagerduty_configs`.
