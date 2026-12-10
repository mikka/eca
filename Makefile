SHELL := /usr/bin/env bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

APP_NAME            := eca
BIN_DIR             := bin
BIN_PATH            := $(BIN_DIR)/$(APP_NAME)
IMAGE_NAME          ?= eca:latest
KIND_CLUSTER        ?= eca-local
KIND_CONTEXT        := kind-$(KIND_CLUSTER)
KIND_STORE_TYPE     ?= redis
PORT                ?= 8080

ECA_ADDR            ?= :$(PORT)
ECA_DATA_PATH       ?= ./data/maildir
ECA_STORE_TYPE      ?= memory
ECA_DATA_HOST_PATH  ?= $(CURDIR)/data
ECA_TEST_REDIS_ADDR ?= 127.0.0.1:6379
ENRON_URL           ?= https://www.cs.cmu.edu/~enron/enron_mail_20150507.tar.gz
DATA_ARCHIVE        ?= data/enron_mail_20150507.tar.gz

.PHONY: help clean fetch-data \
	build run tidy fmt fmt-check \
	vet lint vuln test test-short test-cover test-redis check \
	docker-build compose-up compose-down compose-clean compose-logs \
	kind-up kind-forward kind-status kind-logs kind-down \
	api-start api-status api-top

##@ General

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

clean: ## Remove built binaries and coverage files
	rm -rf $(BIN_DIR) coverage.out coverage.html

fetch-data: ## Download the Enron 2015 .tar.gz dataset into data/
	@mkdir -p $$(dirname "$(DATA_ARCHIVE)")
	@if [ -f "$(DATA_ARCHIVE)" ]; then \
		echo "Dataset archive already exists at $(DATA_ARCHIVE)"; \
	else \
		echo "Downloading $(ENRON_URL) -> $(DATA_ARCHIVE)"; \
		curl -fSL "$(ENRON_URL)" -o "$(DATA_ARCHIVE).part"; \
		mv "$(DATA_ARCHIVE).part" "$(DATA_ARCHIVE)"; \
	fi

##@ Build & Run

build: ## Compile binary to bin/eca
	@mkdir -p $(BIN_DIR)
	go build -trimpath -o $(BIN_PATH) ./cmd/eca

run: ## Run service locally with Go (override ECA_STORE_TYPE, ECA_DATA_PATH)
	ECA_ADDR=$(ECA_ADDR) ECA_DATA_PATH=$(ECA_DATA_PATH) ECA_STORE_TYPE=$(ECA_STORE_TYPE) go run ./cmd/eca

tidy: ## Tidy and check Go module dependencies
	go mod tidy
	go mod verify

fmt: ## Format all Go source files
	gofmt -s -w .

fmt-check: ## Fail if any Go source file needs formatting
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi

##@ Test & Quality

vet: ## Run go vet across all packages
	go vet ./...

lint: ## Run golangci-lint across all packages
	golangci-lint run ./...

vuln: ## Run govulncheck vulnerability scan
	govulncheck ./...

test: ## Run all unit tests with race detector
	go test -race -v ./...

test-short: ## Run unit tests quickly without race detector
	go test ./...

test-cover: ## Run tests with race detector and show coverage summary
	go test -race -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

test-redis: ## Run live Redis integration test (set ECA_TEST_REDIS_ADDR)
	ECA_TEST_REDIS_ADDR=$(ECA_TEST_REDIS_ADDR) go test -race -v -run TestRedisStoreLiveIntegration ./internal/store/redis

check: fmt-check vet lint vuln build test ## Run format check, vet, lint, vuln, build, and tests

##@ Docker & Compose

docker-build: ## Build container image
	docker build -t $(IMAGE_NAME) .

compose-up: ## Build and start eca with Redis via Docker Compose
	docker compose up -d --build

compose-down: ## Stop Docker Compose stack and keep Redis volume
	docker compose down

compose-clean: ## Stop Docker Compose stack and remove Redis volume
	docker compose down -v

compose-logs: ## Stream logs from Docker Compose services
	docker compose logs -f

##@ Kubernetes (kind)

kind-up: docker-build ## Create kind cluster, load image, and deploy eca with Redis
	@if ! kind get clusters | grep -qx "$(KIND_CLUSTER)"; then \
		printf 'kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\nnodes:\n  - role: control-plane\n    extraMounts:\n      - hostPath: %s\n        containerPath: /enron-data\n        readOnly: true\n' "$(ECA_DATA_HOST_PATH)" \
			| kind create cluster --name "$(KIND_CLUSTER)" --config -; \
	fi
	kind load docker-image "$(IMAGE_NAME)" --name "$(KIND_CLUSTER)"
	kubectl --context "$(KIND_CONTEXT)" apply -f deploy/k8s/kind-storage.yaml
	kubectl --context "$(KIND_CONTEXT)" apply -f deploy/k8s/redis.yaml
	kubectl --context "$(KIND_CONTEXT)" apply -f deploy/k8s/configmap.yaml
	kubectl --context "$(KIND_CONTEXT)" patch configmap eca-config --type merge -p '{"data":{"ECA_STORE_TYPE":"$(KIND_STORE_TYPE)"}}'
	kubectl --context "$(KIND_CONTEXT)" apply -f deploy/k8s/deployment.yaml
	kubectl --context "$(KIND_CONTEXT)" apply -f deploy/k8s/service.yaml
	kubectl --context "$(KIND_CONTEXT)" rollout restart deployment/eca
	kubectl --context "$(KIND_CONTEXT)" rollout status deployment/eca-redis --timeout=120s
	kubectl --context "$(KIND_CONTEXT)" rollout status deployment/eca --timeout=120s
	@echo "Ready. Run 'make kind-forward' to expose eca at http://localhost:$(PORT)"

kind-forward: ## Forward local port to eca service in kind
	kubectl --context "$(KIND_CONTEXT)" port-forward svc/eca $(PORT):80

kind-status: ## Show pods, services, and PVCs in kind cluster
	kubectl --context "$(KIND_CONTEXT)" get pods,svc,pvc

kind-logs: ## Stream eca logs from kind cluster
	kubectl --context "$(KIND_CONTEXT)" logs -f deployment/eca

kind-down: ## Delete the local kind cluster
	kind delete cluster --name "$(KIND_CLUSTER)"

##@ API Helpers

api-start: ## Send POST /start to running service
	curl -i -X POST http://localhost:$(PORT)/start

api-status: ## Send GET /status to running service
	curl -s http://localhost:$(PORT)/status && echo

api-top: ## Send GET /top-senders to running service
	curl -s http://localhost:$(PORT)/top-senders && echo
