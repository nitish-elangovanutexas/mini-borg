# `make check` runs what CI runs.

SEEDS ?= 10000
START ?= 1
LOAD ?= raft
STATICCHECK = go tool -modfile=tools/go.mod staticcheck

.PHONY: build
build: ## Build all binaries into bin/
	go build -o bin/ ./cmd/...

.PHONY: test
test: ## Run all tests, including a small seed sweep
	go test ./...

.PHONY: race
race: ## Run all tests under the race detector
	go test -race ./...

.PHONY: test-cgroups
test-cgroups: ## Prove that CPU and memory limits are enforced; needs a delegated cgroup
	MINI_BORG_CGROUP_TESTS=1 go test -count=1 -v -exec "$(CURDIR)/scripts/with-cgroup.sh" ./internal/executor

.PHONY: lint
lint: ## gofmt, vet, staticcheck, and no simulator code in binaries
	@test -z "$$(gofmt -l cmd internal)" || { gofmt -l cmd internal; echo "run gofmt"; exit 1; }
	go vet ./...
	$(STATICCHECK) ./...
	@! go list -deps ./cmd/... | grep internal/sim || { echo "a binary imports the simulator"; exit 1; }

.PHONY: sweep
sweep: ## Run SEEDS simulator seeds from START
	go test ./internal/sim -run TestSweep -count=1 -v -timeout 60m -sim.seeds $(SEEDS) -sim.start $(START)

.PHONY: replay
replay: ## Replay one simulator seed with a full trace: make replay LOAD=raft SEED=42
	@test -n "$(SEED)" || { echo "usage: make replay LOAD=<raft|cluster> SEED=<seed>"; exit 2; }
	go test ./internal/sim -run TestSeed -count=1 -v -sim.load $(LOAD) -sim.seed $(SEED)

.PHONY: mutation
mutation: ## Break the code on purpose and check that tests notice
	scripts/mutation-test.sh

.PHONY: proto
proto: ## Regenerate protobuf code with pinned tools
	scripts/generate-proto.sh

.PHONY: proto-check
proto-check: proto ## Fail if the committed protobuf code is stale
	git diff --exit-code -- proto

.PHONY: demo
demo: ## Run 3 nodes, kill the leader, watch recovery
	scripts/demo.sh 3

.PHONY: bench
bench: build ## Measure failover, task recovery and placement; leave the machine idle meanwhile
	bin/bench failover
	bin/bench failover -nodes 5
	bin/bench recovery
	bin/bench recovery -kill-when-disconnected 5s
	bin/bench throughput

.PHONY: check
check: build lint race test-cgroups proto-check
	$(MAKE) sweep SEEDS=1500

.PHONY: help
help:
	@grep -hE '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed -E 's/^([a-z-]+):.*## /\1\t/' | expand -t 14
