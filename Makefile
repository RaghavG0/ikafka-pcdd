# ikafka-pcdd developer commands. Requires Go (>= 1.21; the toolchain named in
# go.mod is fetched automatically), Docker with Compose v2, and make.
SHELL := /bin/bash
CONFIG ?= configs/dev.yaml
BENCH ?= experiments/configs/bench.yaml
WL ?= experiments/workloads/w_paper.yaml

.PHONY: help up down clean logs ps build test test-integration test-all lint produce consume-range consume-rt run bench analyze ml-setup ml-test

help: ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-18s %s\n", $$1, $$2}'

up: ## build and start Kafka (KRaft + tiered storage), wait until healthy
	@mkdir -p .data/remote && chmod 777 .data/remote
	docker compose up -d --build --wait

down: ## stop Kafka, keep data
	docker compose down

clean: ## stop Kafka and delete all broker and cold-tier data
	docker compose down -v
	rm -rf ./.data

logs: ## follow broker logs
	docker compose logs -f kafka

ps: ## show container status
	docker compose ps

build: ## compile all Go binaries into ./bin
	go build -o bin/ ./cmd/...

test: ## unit tests (no Kafka needed)
	go test ./...

test-integration: ## integration tests against the running broker (make up first)
	IKAFKA_IT_REQUIRE=1 go test -tags integration -count=1 -v ./tests/integration/... ./tests/workloads/... ./internal/policy/...

test-all: test test-integration ## unit + integration

lint: ## gofmt check and go vet
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)
	go vet ./...
	go vet -tags integration ./tests/...

produce: ## produce 20 events per type to the default topic
	go run ./cmd/producer -config $(CONFIG) -count 20

consume-range: ## read offsets 0..10 of the default topic (backtracking primitive)
	go run ./cmd/consumer -config $(CONFIG) -from 0 -to 10

consume-rt: ## real-time group consumer, stop after 140 records
	go run ./cmd/consumer -config $(CONFIG) -group rt -max 140

run: ## run one experiment: make run BENCH=experiments/configs/bench.yaml WL=experiments/workloads/w_paper.yaml
	go run ./cmd/ikafka -bench $(BENCH) -workload $(WL) -seed $(or $(SEED),42)

bench: ## benchmark matrix (7 workloads x 3 seeds, ~45-60 min): PARALLEL=6 SEEDS="1 2 3" WORKLOADS="..."
	experiments/scripts/run_bench.sh

analyze: ## tables and plots from finished benchmark runs into experiments/results/bench
	.venv/bin/python experiments/analysis/analyze_bench.py --runs experiments/runs/bench --out experiments/results/bench

ml-setup: ## create .venv and install the Python analytics stack (CPU only)
	python3 -m venv .venv && .venv/bin/pip install -q -r ml/requirements.txt

ml-test: ## Python unit tests
	.venv/bin/python -m pytest -q ml/tests
