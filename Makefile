# Distributed_Raft_KV — developer tasks. Run `make help` for the list.

GO      ?= go
COMPOSE ?= docker compose -f deploy/docker-compose.yml

.PHONY: help build test race vet fmt cover tidy ci demo up down status clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-8s\033[0m %s\n", $$1, $$2}'

build: ## Compile both binaries into ./bin
	$(GO) build -o bin/raftkvd ./cmd/raftkvd
	$(GO) build -o bin/raftctl ./cmd/raftctl

test: ## Run the test suite
	$(GO) test ./...

race: ## Run tests under the race detector (needs cgo; do this before pushing)
	$(GO) test -race ./...

vet: ## Run go vet
	$(GO) vet ./...

fmt: ## Format all Go code
	gofmt -w .

cover: ## Run tests and print a coverage report
	$(GO) test -covermode=atomic -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -n 1

tidy: ## Tidy go.mod
	$(GO) mod tidy

ci: vet test ## What CI runs locally (vet + test); use `make race` for the full check
	@gofmt -l . | (! grep .) && echo "gofmt: clean"

demo: ## Live failover demo: 5-node cluster, kill the leader, prove data survives (needs only Go + curl)
	@bash scripts/demo.sh

up: ## Build images and start the 5-node cluster
	$(COMPOSE) up --build -d

down: ## Tear down the cluster and its volumes
	$(COMPOSE) down -v

status: ## Print cluster status (Definition of Done #1: exactly 1 LEADER)
	$(GO) run ./cmd/raftctl status

clean: ## Remove build output and coverage files
	rm -rf bin coverage.out
