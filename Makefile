SHELL := /bin/bash
.DEFAULT_GOAL := help

LOCALBIN              ?= $(CURDIR)/bin/tools
GOLANGCI_LINT         ?= $(LOCALBIN)/golangci-lint
GOLANGCI_LINT_VERSION ?= v2.15.0
FUZZTIME              ?= 10s
BENCHTIME             ?= 1s

.PHONY: help test lint lint-fix fuzz bench check-deps check-sleep ci tools

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "%-18s %s\n", $$1, $$2}'

test: ## Run all tests with the race detector
	go test -race -count=1 ./...

lint: $(GOLANGCI_LINT) ## Run golangci-lint v2
	$(GOLANGCI_LINT) run ./...

lint-fix: $(GOLANGCI_LINT) ## Run golangci-lint with auto-fix
	$(GOLANGCI_LINT) run --fix ./...

fuzz: ## Run every fuzz target for FUZZTIME (default 10s) each
	@set -e; for pkg in $$(go list ./...); do \
		for target in $$(go test -list '^Fuzz' $$pkg | grep '^Fuzz' || true); do \
			echo "fuzz $$pkg $$target"; \
			go test $$pkg -run='^$$' -fuzz="^$$target$$" -fuzztime=$(FUZZTIME); \
		done; \
	done

bench: ## Run benchmarks with allocation counts
	go test -run='^$$' -bench=. -benchmem -benchtime=$(BENCHTIME) ./...

check-deps: ## C7: the root module requires nothing and imports only the standard library
	@! grep -q '^require' go.mod || { echo "go.mod must have no require"; exit 1; }
	@bad=$$(go list -deps ./... | grep -E '^[^/]+\.[^/]+/' | grep -v '^github.com/tx0tx/retry' || true); \
		test -z "$$bad" || { echo "non-std dependencies:"; echo "$$bad"; exit 1; }

check-sleep: ## C4: no time.Sleep in tests (use testing/synctest)
	@! grep -rn --include='*_test.go' 'time\.Sleep' . || { echo "time.Sleep in a test"; exit 1; }

ci: lint test check-deps check-sleep ## Everything CI runs

tools: $(GOLANGCI_LINT) ## Install dev tools to bin/tools

$(GOLANGCI_LINT):
	@mkdir -p $(LOCALBIN)
	@test -s $@ || GOBIN=$(LOCALBIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
