.DEFAULT_GOAL := help

# Pinned tool versions (update together with README and CI)
GOLANGCI_LINT_VERSION := v1.64.8
GOIMPORTS_VERSION     := v0.54.0
MIGRATE_VERSION       := dev

GO_MODULE := github.com/rizzsv/warticket-flashsale
COMPOSE_FILE := deploy/docker-compose.dev.yml

ifeq ($(OS),Windows_NT)
	SHELL := sh.exe
	BIN_EXT := .exe
	RACE_ENV := CGO_ENABLED=1 PATH="/c/msys64/ucrt64/bin:$$PATH"
else
	SHELL := /bin/sh
	BIN_EXT :=
	RACE_ENV :=
endif

.PHONY: help run run-worker build test test-integration lint fmt tidy compose-up compose-down migrate-up migrate-down migrate-new

help: ## Show available Make targets
	@sh -c 'awk '\''BEGIN {FS = ":.*##"; printf "\nUsage:\n  make <target>\n\nTargets:\n"} /^[a-zA-Z0-9_-]+:.*?## / { printf "  %-18s %s\n", $$1, $$2 }'\'' $(MAKEFILE_LIST)'

run: ## Run the HTTP API server locally
	go run ./cmd/api

run-worker: ## Run the background queue worker locally
	go run ./cmd/worker

build: ## Build project binaries into bin/
	go build -o bin/api$(BIN_EXT) ./cmd/api
	@if [ -f cmd/worker/main.go ]; then go build -o bin/worker$(BIN_EXT) ./cmd/worker; fi

test: ## Run unit tests with race detector and coverage
	$(RACE_ENV) go test -race -cover ./...

test-integration: ## Run integration tests (requires integration build tag)
	$(RACE_ENV) go test -race -tags=integration -cover ./...

lint: ## Run golangci-lint (pinned v1.64.8)
	golangci-lint run ./...

fmt: ## Format Go files with gofmt and goimports (v0.54.0)
	gofmt -w .
	goimports -w -local $(GO_MODULE) .

tidy: ## Clean up go.mod and go.sum
	go mod tidy

compose-up: ## Start local dev Postgres and Redis containers
	docker compose -f $(COMPOSE_FILE) up -d

compose-down: ## Stop local dev containers
	docker compose -f $(COMPOSE_FILE) down

migrate-up: ## Apply all pending up migrations (requires DATABASE_URL)
	@if [ -z "$(DATABASE_URL)" ]; then echo "DATABASE_URL is required" && exit 1; fi
	migrate -path migrations -database "$(DATABASE_URL)" up

migrate-down: ## Roll back the latest migration (requires DATABASE_URL)
	@if [ -z "$(DATABASE_URL)" ]; then echo "DATABASE_URL is required" && exit 1; fi
	migrate -path migrations -database "$(DATABASE_URL)" down 1

migrate-new: ## Create a new SQL migration pair (usage: make migrate-new name=init)
	@if [ -z "$(name)" ]; then echo "name is required, e.g. make migrate-new name=init" && exit 1; fi
	migrate create -ext sql -dir migrations -seq $(name)
