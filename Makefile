# Lemnis Makefile

.PHONY: all build clean run-worker run-server up down logs vet test

# Environment variables for local development
export POSTGRES_DSN ?= postgres://temporal:temporal@localhost:5432/temporal
export TEMPORAL_ADDRESS ?= localhost:7233
export LISTEN_ADDR ?= :8090
export WORK_DIR ?= .

all: build

## 🚀 Infrastructure
up: ## Start Temporal and PostgreSQL via Docker Compose
	docker-compose up -d

down: ## Stop and remove Docker Compose containers
	docker-compose down

logs: ## View logs from Docker Compose containers
	docker-compose logs -f

## 🏗 Build & Test
build: ## Build the worker and server binaries
	@mkdir -p bin
	go build -o bin/worker cmd/worker/main.go
	go build -o bin/server cmd/server/main.go
	@echo "Build complete! Binaries are in the bin/ directory."

vet: ## Run go vet
	go vet ./...

test: ## Run tests
	go test -v ./...

clean: ## Remove build artifacts
	rm -rf bin/

## 🏃 Run (Local Dev)
run-worker: ## Run the Temporal Worker (requires OPENAI_API_KEY)
	@if [ -z "$(OPENAI_API_KEY)" ]; then echo "Error: OPENAI_API_KEY is not set"; exit 1; fi
	go run cmd/worker/main.go

run-server: ## Run the REST API Server
	go run cmd/server/main.go

## 🆘 Help
help: ## Display this help message
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)
