SHELL := /bin/bash
.DEFAULT_GOAL := help

LOCALBIN              ?= $(CURDIR)/bin/tools
GOLANGCI_LINT         ?= $(LOCALBIN)/golangci-lint
GOLANGCI_LINT_VERSION ?= v2.15.0
FUZZTIME              ?= 10s
BENCHTIME             ?= 1s
BENCHCOUNT            ?= 5
# The root module plus the adapter modules that carry third-party dependencies (go.work ties them together
# for local development; consumers never need it). Keep in step with release-please-config.json.
ADAPTER_MODULES       := pkg/retrygrpc pkg/retryconnect pkg/retryotel
MODULES               := . $(ADAPTER_MODULES)

.PHONY: help test lint lint-fix fuzz bench bench-compare check-deps check-modules check-sleep ci tools

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "%-18s %s\n", $$1, $$2}'

test: ## Run all tests with the race detector, in every module
	@set -e; for m in $(MODULES); do echo "test $$m"; (cd $$m && go test -race -count=1 ./...); done

lint: $(GOLANGCI_LINT) ## Run golangci-lint v2 in every module
	@set -e; for m in $(MODULES); do echo "lint $$m"; (cd $$m && $(GOLANGCI_LINT) run --config $(CURDIR)/.golangci.yaml ./...); done

lint-fix: $(GOLANGCI_LINT) ## Run golangci-lint with auto-fix in every module
	@set -e; for m in $(MODULES); do echo "lint-fix $$m"; (cd $$m && $(GOLANGCI_LINT) run --fix --config $(CURDIR)/.golangci.yaml ./...); done

fuzz: ## Run every fuzz target for FUZZTIME (default 10s) each, in every module
	@set -e; for m in $(MODULES); do (cd $$m; for pkg in $$(go list ./...); do \
		for target in $$(go test -list '^Fuzz' $$pkg | grep '^Fuzz' || true); do \
			echo "fuzz $$pkg $$target"; \
			go test $$pkg -run='^$$' -fuzz="^$$target$$" -fuzztime=$(FUZZTIME); \
		done; \
	done); done

bench: ## Run benchmarks with allocation counts, in every module
	@set -e; for m in $(MODULES); do (cd $$m && go test -run='^$$' -bench=. -benchmem -benchtime=$(BENCHTIME) ./...); done

# bench/ is a separate module (not in MODULES, and not matched by ./... of the root), so the libraries it compares
# against never reach the root's go.mod or check-deps.
bench-compare: ## Compare with backoff, failsafe-go and gobreaker: bench/ tests, then its benchmarks (BENCHCOUNT runs each)
	@cd bench && go test -race -count=1 ./... && go test -count=1 -run='^TestRetryAmplification' -v . \
		&& go test -run='^$$' -bench=. -benchmem -benchtime=$(BENCHTIME) -count=$(BENCHCOUNT) .

check-deps: ## C7: the root module requires nothing and imports only the standard library
	@! grep -q '^require' go.mod || { echo "go.mod must have no require"; exit 1; }
	@bad=$$(go list -deps ./... | grep -E '^[^/]+\.[^/]+/' | grep -v '^github.com/tx0tx/retry' || true); \
		test -z "$$bad" || { echo "non-std dependencies:"; echo "$$bad"; exit 1; }

check-modules: ## D12: adapter modules require the root by version, never by replace, and a go.work lists every module
	@for m in $(ADAPTER_MODULES); do \
		! grep -q '^replace' $$m/go.mod || { echo "$$m/go.mod has a replace directive; use go.work"; exit 1; }; \
		grep -qE '^(require )?[[:space:]]*github.com/tx0tx/retry v' $$m/go.mod || { echo "$$m/go.mod must require the root module"; exit 1; }; \
	done; \
	for m in $(MODULES); do \
		grep -qE "^[[:space:]]+(\./)?$$m/?$$" go.work || [ "$$m" = "." ] || { echo "go.work does not use $$m"; exit 1; }; \
	done

check-sleep: ## C4: no time.Sleep in tests (use testing/synctest)
	@! grep -rn --include='*_test.go' 'time\.Sleep' . || { echo "time.Sleep in a test"; exit 1; }

ci: lint test check-deps check-modules check-sleep ## Everything CI runs

tools: $(GOLANGCI_LINT) ## Install dev tools to bin/tools

$(GOLANGCI_LINT):
	@mkdir -p $(LOCALBIN)
	@test -s $@ || GOBIN=$(LOCALBIN) go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)
