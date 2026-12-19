SHELL := /bin/bash
GO    ?= go
IMG   ?= go-event-ingest
COMPOSE := docker compose --env-file .env -f deploy/compose/compose.yaml

.PHONY: demo tf-check load drills kind-up kind-e2e kind-down helm-lint apikey pages dashboards test-alerts help build test test-integration lint vet fmt cover up down logs images clean
help: ## list targets
	@grep -E '^[a-zA-Z_-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

build: ## build all binaries into bin/
	CGO_ENABLED=0 $(GO) build -trimpath -o bin/ ./cmd/...

test: ## unit tests with the race detector
	$(GO) test -race -count=1 ./...

test-integration: ## integration tests (needs Docker)
	$(GO) test -race -count=1 -tags=integration ./...

lint: ## golangci-lint
	golangci-lint run ./...

vet: ## go vet
	$(GO) vet ./...

fmt: ## format code
	golangci-lint fmt ./...

cover: ## coverage report
	$(GO) test -race -coverprofile=coverage.out ./... && $(GO) tool cover -func=coverage.out | tail -1

up: ## start the local stack (docker compose)
	@scripts/dev-env.sh
	$(COMPOSE) up -d --build --wait

down: ## stop the local stack and delete volumes
	@scripts/dev-env.sh >/dev/null
	$(COMPOSE) down -v

logs: ## tail stack logs
	@scripts/dev-env.sh >/dev/null
	$(COMPOSE) logs -f --tail=50

images: ## build container images
	for c in ingest-api sink query-api pager topics; do docker build --build-arg CMD=$$c -t $(IMG)/$$c:dev . || exit 1; done

apikey: ## generate a random API key and its SHA-256 for TENANTS_JSON
	@k=$$(openssl rand -hex 24); echo "key:        $$k"; echo "key_sha256: $$(printf %s $$k | shasum -a 256 | cut -c1-64)"

dashboards: ## regenerate Grafana dashboards from code
	python3 deploy/grafana/gen_dashboards.py

PROM_IMG := prom/prometheus:v3.17.0
AM_IMG   := prom/alertmanager:v0.35.1
test-alerts: ## validate + unit-test alert rules and Alertmanager config (promtool/amtool)
	python3 deploy/prometheus/gen_rules.py >/dev/null
	docker run --rm -v "$(CURDIR)/deploy/prometheus:/p:ro" --entrypoint promtool $(PROM_IMG) check rules /p/rules/slo.yml
	docker run --rm -v "$(CURDIR)/deploy/prometheus:/p:ro" -w /p/tests --entrypoint promtool $(PROM_IMG) test rules alerts_test.yml
	docker run --rm -v "$(CURDIR)/deploy/alertmanager:/a:ro" --entrypoint amtool $(AM_IMG) check-config /a/alertmanager.yml

pages: ## show notifications received by the local pager (PagerDuty stand-in)
	@curl -s -H "Authorization: Bearer $$(cat deploy/compose/.secrets/pager-token)" localhost:8090/v1/notifications | python3 -m json.tool

demo: ## scripted 5-minute live demo (needs `make up`; Enter advances)
	scripts/demo.sh

load: ## k6 load test (RATE req/s x BATCH events for DURATION)
	@source .dev-keys && k6 run -e API_KEY=$$ACME_KEY -e RATE=$${RATE:-200} -e BATCH=$${BATCH:-100} -e DURATION=$${DURATION:-60s} loadtest/ingest.js

drills: ## failure drills with a zero-loss check (DRILL=broker|clickhouse|sink|noisy-tenant|all)
	scripts/drills.sh $${DRILL:-all}

tf-check: ## terraform fmt/validate/tflint/checkov/test (no AWS account, nothing applied)
	cd terraform && terraform fmt -recursive -check && terraform init -backend=false -input=false >/dev/null && terraform validate
	cd terraform && tflint --init >/dev/null && tflint
	cd terraform && checkov -d . --framework terraform --quiet --compact --skip-path .terraform
	cd terraform && terraform test

kind-up: ## kind cluster + infra + Helm chart + end-to-end check (keeps the cluster)
	scripts/kind-e2e.sh --keep

kind-e2e: ## same as kind-up, then deletes the cluster
	scripts/kind-e2e.sh

kind-down: ## delete the kind cluster
	kind delete cluster --name ingest

helm-lint: ## helm lint + kubeconform on the rendered chart
	helm lint deploy/helm/go-event-ingest
	helm template t deploy/helm/go-event-ingest | kubeconform -strict -summary

clean:
	rm -rf bin coverage.out
