#!/usr/bin/env bash
# Creates a gitignored .env with random local API keys on first `make up`.
# Keys are written to .dev-keys (gitignored) so you can use them with curl/k6.
set -euo pipefail
cd "$(dirname "$0")/.."
gen() { openssl rand -hex 24; }
hash() { printf %s "$1" | shasum -a 256 | cut -c1-64; }
touch .env
if grep -q "^TENANTS_JSON=" .env; then :; else
ka=$(gen); kg=$(gen)
cat > .dev-keys <<KEYS
ACME_KEY=$ka
GLOBEX_KEY=$kg
KEYS
cat >> .env <<ENV
TENANTS_JSON=[{"id":"acme","key_sha256":"$(hash "$ka")","events_per_sec":100000,"burst":100000},{"id":"globex","key_sha256":"$(hash "$kg")","events_per_sec":2000,"burst":4000}]
ENV
echo "added tenants to .env, keys in .dev-keys"
fi
mkdir -p deploy/compose/.secrets
if [[ ! -s deploy/compose/.secrets/pager-token ]]; then
  (umask 077; gen > deploy/compose/.secrets/pager-token)
  chmod 644 deploy/compose/.secrets/pager-token # read by non-root containers; dir is gitignored
fi
if ! grep -q "^GRAFANA_ADMIN_PASSWORD=" .env; then
  echo "GRAFANA_ADMIN_PASSWORD=$(gen)" >> .env
fi
if ! grep -q "^CLICKHOUSE_READER_PASSWORD=" .env; then
  echo "CLICKHOUSE_READER_PASSWORD=$(gen)" >> .env
fi
if ! grep -q "^CLICKHOUSE_PASSWORD=" .env; then
  echo "CLICKHOUSE_PASSWORD=$(gen)" >> .env
  echo "added CLICKHOUSE_PASSWORD to .env"
fi
