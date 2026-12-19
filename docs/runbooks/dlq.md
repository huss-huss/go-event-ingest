# DLQReceivingRecords

**Means:** records landed in `events.dlq.v1`, either because they could not be decoded or because
ClickHouse permanently rejected them. Ticket severity: the pipeline keeps flowing.

**Inspect:** `rpk topic consume events.dlq.v1 -n 5 -f '%h\n%v\n'`. Headers `dlq.error`,
`dlq.source_topic/partition/offset` say why and where each record came from.

**Act**
- Decode errors: a producer other than ingest-api is writing to the topic, or a schema change was rolled
  out wrong. Find the source in the `tenant` header and the time.
- ClickHouse rejections: compare the schema with the record. Fix the schema or the code, then replay. To
  replay, consume from the DLQ and re-produce to `events.v1`; dedup makes this safe to repeat.
- DLQ retention is 14 days. Replay before then.
