SHELL := /bin/bash
GO    ?= go
IMG   ?= go-event-ingest
COMPOSE := docker compose --env-file .env -f deploy/compose/compose.yaml

.PHONY: apikey help build test test-integration lint vet fmt cover up down logs images clean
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
	for c in ingest-api sink query-api; do docker build --build-arg CMD=$$c -t $(IMG)/$$c:dev . || exit 1; done

apikey: ## generate a random API key and its SHA-256 for TENANTS_JSON
	@k=$$(openssl rand -hex 24); echo "key:        $$k"; echo "key_sha256: $$(printf %s $$k | shasum -a 256 | cut -c1-64)"

dashboards: ## regenerate Grafana dashboards from code
	python3 deploy/grafana/gen_dashboards.py

clean:
	rm -rf bin coverage.out
