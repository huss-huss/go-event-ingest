#!/usr/bin/env bash
# Creates a gitignored .env with random local API keys on first `make up`.
# Keys are written to .dev-keys (gitignored) so you can use them with curl/k6.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -f .env ]] && exit 0
gen() { openssl rand -hex 24; }
hash() { printf %s "$1" | shasum -a 256 | cut -c1-64; }
ka=$(gen); kg=$(gen)
cat > .dev-keys <<KEYS
ACME_KEY=$ka
GLOBEX_KEY=$kg
KEYS
cat > .env <<ENV
TENANTS_JSON=[{"id":"acme","key_sha256":"$(hash "$ka")","events_per_sec":20000,"burst":40000},{"id":"globex","key_sha256":"$(hash "$kg")","events_per_sec":2000,"burst":4000}]
ENV
echo "created .env and .dev-keys (local API keys)"
