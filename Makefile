.DEFAULT_GOAL := help

# Pinned tool versions (update together with README and CI)
GOLANGCI_LINT_VERSION := v1.64.8
GOIMPORTS_VERSION     := v0.54.0
SQLC_VERSION          := v1.31.1
MIGRATE_VERSION       := dev

GO_MODULE    := github.com/rizzsv/warticket-flashsale
COMPOSE_FILE := deploy/docker-compose.dev.yml
ENV_FILE     := $(if $(wildcard .env),.env,.env.example)

ifeq ($(OS),Windows_NT)
	SHELL := sh.exe
	BIN_EXT := .exe
	RACE_ENV := CGO_ENABLED=1 PATH="/c/msys64/ucrt64/bin:$$PATH"
else
	SHELL := /bin/sh
	BIN_EXT :=
	RACE_ENV :=
endif

# Load unset environment variables from ENV_FILE without overwriting caller overrides.
define LOAD_ENV
while IFS= read -r line || [ -n "$$line" ]; do \
	line=$${line%$$'\r'}; \
	case "$$line" in ""|\#*) continue ;; esac; \
	key=$${line%%=*}; \
	val=$${line#*=}; \
	eval "cur=\"\$${$$key:-}\""; \
	if [ -z "$$cur" ]; then export "$$key=$$val"; fi; \
done < "$(ENV_FILE)"
endef

.PHONY: loadtest-up loadtest-down loadtest-seed loadtest-run loadtest-verify
.PHONY: help run run-worker run-paysim mq-ping verify-summary build test cover test-integration test-resilience test-e2e lint fmt tidy sqlc compose-up compose-down compose-logs db-ready migrate-up migrate-down migrate-status migrate-new seed psql redis-cli

help: ## Show available Make targets
	@sh -c 'awk '\''BEGIN {FS = ":.*##"; printf "\nUsage:\n  make <target>\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*?## / { printf "  %-18s %s\n", $$1, $$2 }'\'' $(MAKEFILE_LIST)'

run: ## Run the HTTP API server locally (loads .env or .env.example)
	@$(LOAD_ENV); go run ./cmd/api

run-worker: ## Run the background worker (reservation sweeper) locally
	@$(LOAD_ENV); go run ./cmd/worker

verify-summary: ## Compare the sales read model (sales_summary) with a direct count over PAID orders; exit 1 on mismatch
	@$(LOAD_ENV); go run ./cmd/verifysummary

mq-ping: ## Publish one confirmed test message to RabbitMQ; the worker logs "diagnostics ping consumed"
	@$(LOAD_ENV); go run ./cmd/mqping

run-paysim: ## Run the payment gateway simulator locally (loads .env or .env.example)
	@$(LOAD_ENV); go run ./cmd/paysim

build: ## Build project binaries into bin/
	go build -o bin/api$(BIN_EXT) ./cmd/api
	@if [ -f cmd/worker/main.go ]; then go build -o bin/worker$(BIN_EXT) ./cmd/worker; fi
	go build -o bin/paysim$(BIN_EXT) ./cmd/paysim
	go build -o bin/mqping$(BIN_EXT) ./cmd/mqping
	go build -o bin/verifysummary$(BIN_EXT) ./cmd/verifysummary

test: ## Run unit tests with race detector and write coverage.out
	$(RACE_ENV) go test -race -coverprofile=coverage.out ./...

cover: test ## Print coverage summary per function and generate coverage.html
	go tool cover -func=coverage.out
	go tool cover -html=coverage.out -o coverage.html

test-integration: ## Run Testcontainers integration tests (requires Docker only)
	$(RACE_ENV) go test -race -tags=integration -cover ./...

test-resilience: ## Run the W4-07 resilience suite alone: worker stopped, broker restarted, duplicates, poison (requires Docker only)
	$(RACE_ENV) go test -race -tags=integration -count=1 -timeout 5m -v ./test/resilience/...

# No -race here: bcrypt (cost 12, pure Go) takes ~5 s per hash under the race detector, which would push the
# suite far past its 2-minute budget. The same code runs with -race in `make test` and `make test-integration`.
test-e2e: ## Run the end-to-end checkout suite: real API + payment simulator + worker over HTTP (requires Docker only)
	go test -tags=e2e -count=1 -timeout 5m ./test/e2e/...

lint: ## Run golangci-lint (pinned v1.64.8)
	golangci-lint run ./...

fmt: ## Format Go files with gofmt and goimports (v0.54.0)
	gofmt -w .
	goimports -w -local $(GO_MODULE) .

tidy: ## Clean up go.mod and go.sum
	go mod tidy

sqlc: ## Generate type-safe SQL code using sqlc (v1.31.1)
	sqlc generate

compose-up: ## Start local dev Postgres, Redis, RabbitMQ, Mailpit and the payment simulator and wait until healthy
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) up -d --wait

compose-down: ## Stop local dev containers (preserves persistent volumes)
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) down

compose-logs: ## Tail logs from local dev containers
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) logs -f

db-ready: ## Check Postgres and Redis container readiness
	@$(LOAD_ENV); \
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) exec -T postgres pg_isready -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" && \
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) exec -T redis redis-cli ping

migrate-up: ## Apply all pending up migrations
	@$(LOAD_ENV); \
	test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" && exit 1); \
	migrate -path migrations -database "$$DATABASE_URL" up

migrate-down: ## Roll back the latest migration
	@$(LOAD_ENV); \
	test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" && exit 1); \
	migrate -path migrations -database "$$DATABASE_URL" down 1

migrate-status: ## Print current migration version
	@$(LOAD_ENV); \
	test -n "$$DATABASE_URL" || (echo "DATABASE_URL is required" && exit 1); \
	migrate -path migrations -database "$$DATABASE_URL" version

migrate-new: ## Create a new SQL migration pair (usage: make migrate-new name=init)
	@if [ -z "$(name)" ]; then echo "name is required, e.g. make migrate-new name=init" && exit 1; fi
	migrate create -ext sql -dir migrations -seq $(name)

seed: ## Seed local development events, categories, and dev users (idempotent)
	@$(LOAD_ENV); \
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) exec -T postgres psql -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" < scripts/seed.sql && \
	go run ./cmd/seed

psql: ## Open an interactive psql shell in the dev Postgres container
	@$(LOAD_ENV); \
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) exec postgres psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"

redis-cli: ## Open an interactive redis-cli shell in the dev Redis container
	docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE) exec redis redis-cli

# --- Load test (W5-04): an isolated stack, never the dev database. See loadtest/README.md. ---
LT_USERS      ?= 5000
LT_CATEGORIES ?= VIP:200,Festival:800
LT_LOAD_ENV   := set -a; . loadtest/loadtest.env; set +a

loadtest-up: ## Start a fresh, empty load-test stack (containers + API, worker, payment simulator)
	@sh loadtest/stack.sh up

loadtest-down: ## Stop the load-test stack (only its own processes and containers)
	@sh loadtest/stack.sh down

loadtest-seed: loadtest-up ## Fresh stack, then 1 event of 1,000 tickets and LT_USERS buyers with tokens (loadtest/data/)
	@$(LT_LOAD_ENV); loadtest/.bin/loadtest seed -users $(LT_USERS) -categories "$(LT_CATEGORIES)"

loadtest-run: ## Run the k6 war (VUS=<n> for fewer buyers); summaries go to loadtest/results/
	@sh loadtest/stack.sh k6
	@mkdir -p loadtest/results
	@loadtest/.bin/k6 run $(if $(VUS),-e VUS=$(VUS)) $(if $(RUN),-e RUN_LABEL=$(RUN)) loadtest/war.js

loadtest-verify: ## Check the run sold exactly the quota, without oversell or double tickets; exit 1 otherwise
	@$(LT_LOAD_ENV); loadtest/.bin/loadtest verify $(if $(RUN),-out loadtest/results/$(RUN).verify.json)
