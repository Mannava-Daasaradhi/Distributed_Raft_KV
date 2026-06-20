# Distributed_Raft_KV — dev tasks
# `make help` lists targets.

.PHONY: help build test vet race up down status clean

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN{FS=":.*?## "}{printf "  %-10s %s\n", $$1, $$2}'

build: ## Compile both binaries into ./bin
	go build -o bin/raftkvd ./cmd/raftkvd
	go build -o bin/raftctl ./cmd/raftctl

test: ## Run unit tests (will fail until you implement the TODO cores — that's the guide)
	go test ./...

race: ## Run tests under the race detector (Raft is concurrent — use this often)
	go test -race ./...

vet: ## Static checks
	go vet ./...

up: ## Bring up the 5-node cluster
	docker compose -f deploy/docker-compose.yml up --build -d

down: ## Tear down the cluster
	docker compose -f deploy/docker-compose.yml down -v

status: ## Print cluster status (Definition of Done #1)
	go run ./cmd/raftctl status

clean: ## Remove build output
	rm -rf bin
