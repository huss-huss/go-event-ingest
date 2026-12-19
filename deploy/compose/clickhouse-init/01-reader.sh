#!/bin/bash
# Read-only user for query-api: SELECT on the events database, nothing else.
set -euo pipefail
clickhouse client -u "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" -n <<SQL
CREATE USER IF NOT EXISTS reader IDENTIFIED WITH sha256_password BY '${CLICKHOUSE_READER_PASSWORD}'
  SETTINGS readonly = 2; -- 2: reads only, but per-query limits may be set
GRANT SELECT ON events.* TO reader;
SQL
