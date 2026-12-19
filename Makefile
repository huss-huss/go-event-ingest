SHELL := /bin/bash
GO    ?= go
IMG   ?= go-event-ingest

.PHONY: help build test test-integration lint vet fmt cover up down logs images clean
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
	docker compose -f deploy/compose/compose.yaml up -d --build --wait

down: ## stop the local stack and delete volumes
	docker compose -f deploy/compose/compose.yaml down -v

logs: ## tail stack logs
	docker compose -f deploy/compose/compose.yaml logs -f --tail=50

images: ## build container images
	docker build --build-arg CMD=ingest-api -t $(IMG)/ingest-api:dev .

clean:
	rm -rf bin coverage.out
