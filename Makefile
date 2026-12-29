SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help
.NOTPARALLEL:
unexport CDPATH

GO                  ?= go
GOLANGCI_LINT       ?= golangci-lint
GINKGO              ?= $(GO) run github.com/onsi/ginkgo/v2/ginkgo
GINKGO_FLAGS        ?= --race --covermode=atomic
GOVULNCHECK_VERSION ?= v1.11.0
GOVULNCHECK         ?= $(GO) run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION)
COVERPROFILE        ?= coverprofile.out
GOWORK_STANDALONE   ?= off
SUBMODULES          := pkg/l2/drivers/redis pkg/l2/drivers/valkey pkg/l2/drivers/memcache pkg/l2/drivers/olric pkg/contrib/otel
MAKE_CMD            := $(MAKE)
ROOT_DIR            := $(CURDIR)

##@ General

.PHONY: help
help: ## Display this categorized help message
	@awk 'BEGIN {FS = ":.*## "; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} \
		/^[a-zA-Z0-9_-]+:.*## / { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } \
		/^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)

.PHONY: all
all: check ## Run the full read-only verification suite (alias for check)

.PHONY: validate
validate: pre-commit vet mod-check lint ## Apply pre-commit fixes/formatting, then run vet, mod-check, lint, and silent test (skips redundant fmt-check/fix-check)
	@out=$$(mktemp); trap 'rm -f -- "$$out"' EXIT; \
	status=0; \
	$(MAKE_CMD) --no-print-directory test >"$$out" 2>&1 || status=$$?; \
	if [ "$$status" -ne 0 ]; then \
		cat -- "$$out"; \
		exit "$$status"; \
	fi

.PHONY: clean
clean: ## Remove generated test and coverage artifacts
	rm -f -- "$(COVERPROFILE)" coverage.txt
	@cov_dir=$$(dirname -- "$(COVERPROFILE)"); \
	cov_file=$$(basename -- "$(COVERPROFILE)"); \
	for mod in $(SUBMODULES); do \
		rm -f -- "$$mod/coverage.txt"; \
		if [[ "$(COVERPROFILE)" == */* ]]; then \
			slug="$${mod//\//_}"; \
			rm -f -- "$${cov_dir%/}/$${slug}-$${cov_file}"; \
		else \
			rm -f -- "$$mod/$(COVERPROFILE)"; \
		fi; \
	done

##@ Pre-commit (Mutating)

.PHONY: fix
fix: ## Apply Go automated fixes and modernizers (go fix)
	$(GO) fix ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) fix ./...); \
	done

.PHONY: fmt
fmt: ## Format Go files using .golangci.yml formatters (gofmt, gofumpt, goimports)
	$(GOLANGCI_LINT) fmt ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GOLANGCI_LINT) fmt -c "$(ROOT_DIR)/.golangci.yml" ./...); \
	done

.PHONY: tidy
tidy: ## Tidy Go module dependencies (go.mod / go.sum)
	$(GO) mod tidy
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) mod tidy); \
	done

.PHONY: pre-commit
pre-commit: fix fmt ## Run source-mutating pre-commit tasks in order (fix, then fmt)

##@ Quality Gates (Read-Only)

.PHONY: vet
vet: ## Run Go static analysis (go vet)
	$(GO) vet ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) vet ./...); \
	done

.PHONY: fmt-check
fmt-check: ## Verify formatting matches .golangci.yml without modifying files
	$(GOLANGCI_LINT) fmt --diff ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GOLANGCI_LINT) fmt --diff -c "$(ROOT_DIR)/.golangci.yml" ./...); \
	done

.PHONY: fix-check
fix-check: ## Verify no pending go fix rewrites exist without modifying files
	$(GO) fix -diff ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GO) fix -diff ./...); \
	done

.PHONY: mod-check
mod-check: ## Verify module checksums and go.mod/go.sum tidiness without modifying files
	GOWORK=$(GOWORK_STANDALONE) $(GO) mod verify
	GOWORK=$(GOWORK_STANDALONE) $(GO) mod tidy -diff
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && GOWORK=$(GOWORK_STANDALONE) $(GO) mod verify && GOWORK=$(GOWORK_STANDALONE) $(GO) mod tidy -diff); \
	done

.PHONY: lint
lint: ## Run golangci-lint linters configured in .golangci.yml
	$(GOLANGCI_LINT) run ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && $(GOLANGCI_LINT) run -c "$(ROOT_DIR)/.golangci.yml" ./...); \
	done

.PHONY: test
test: ## Run Ginkgo test suites with race detector and exact 100% statement coverage
	@cov_dir=$$(dirname -- "$(COVERPROFILE)"); \
	cov_file=$$(basename -- "$(COVERPROFILE)"); \
	mkdir -p -- "$$cov_dir"; \
	abs_cov_dir=$$(CDPATH= cd -- "$$cov_dir" && pwd); \
	rm -f -- "$(COVERPROFILE)"; \
	$(GINKGO) run $(GINKGO_FLAGS) --skip-package=pkg/l2/drivers,pkg/contrib/otel --output-dir="$$abs_cov_dir" --coverprofile="$$cov_file" ./...; \
	test -f "$(COVERPROFILE)" || { echo "Error: $(COVERPROFILE) was not generated" >&2; exit 1; }; \
	awk -f "$(ROOT_DIR)/scripts/check-coverage.awk" "$(COVERPROFILE)" >&2; \
	for mod in $(SUBMODULES); do \
		if [[ "$(COVERPROFILE)" == */* ]]; then \
			slug="$${mod//\//_}"; \
			mod_out_dir="$$abs_cov_dir"; \
			mod_cov_file="$${slug}-$${cov_file}"; \
			mod_cov="$${abs_cov_dir%/}/$${mod_cov_file}"; \
		else \
			mod_out_dir="."; \
			mod_cov_file="$$cov_file"; \
			mod_cov="$$mod/$$cov_file"; \
		fi; \
		rm -f -- "$$mod_cov"; \
		(cd "$$mod" && $(GINKGO) run $(GINKGO_FLAGS) --output-dir="$$mod_out_dir" --coverprofile="$$mod_cov_file" ./...); \
		test -f "$$mod_cov" || { echo "Error: $$mod_cov was not generated" >&2; exit 1; }; \
		awk -f "$(ROOT_DIR)/scripts/check-coverage.awk" "$$mod_cov" >&2; \
	done

.PHONY: build-check
build-check: ## Cross-compile (linux/darwin/windows, CGO_ENABLED=0) and compile benchmarks across root and submodules
	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...
	GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./...
	GOWORK=$(GOWORK_STANDALONE) $(GO) test -tags=benchmark -run='^$$' ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && \
			GOOS=linux GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./... && \
			GOOS=darwin GOARCH=arm64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./... && \
			GOOS=windows GOARCH=amd64 CGO_ENABLED=0 GOWORK=$(GOWORK_STANDALONE) $(GO) build ./... && \
			GOWORK=$(GOWORK_STANDALONE) $(GO) test -tags=benchmark -run='^$$' ./...); \
	done

.PHONY: vulncheck
vulncheck: ## Scan for reachable vulnerabilities with govulncheck (requires network)
	GOWORK=$(GOWORK_STANDALONE) $(GOVULNCHECK) ./...
	@for mod in $(SUBMODULES); do \
		(cd "$$mod" && GOWORK=$(GOWORK_STANDALONE) $(GOVULNCHECK) ./...); \
	done

.PHONY: check
check: vet fmt-check fix-check mod-check lint test ## Run all offline read-only quality gates (CI / code-rejection suite)

##@ Release Preflight (Read-Only)

.PHONY: prerelease
prerelease: ## Preflight checks before cutting an RC on next (branch sync, go.mod drift, gates, build, vulncheck)
	@MAKE_BIN="$(MAKE_CMD)" GO="$(GO)" ./scripts/release-preflight.sh prerelease

.PHONY: release
release: ## Preflight checks before cutting a stable release on main (branch state, gates, build, vulncheck)
	@MAKE_BIN="$(MAKE_CMD)" GO="$(GO)" ./scripts/release-preflight.sh release

##@ Informative (Non-Gating)

.PHONY: benchmark
benchmark: ## Run opt-in Ginkgo/gmeasure benchmarks
	$(GINKGO) run -v --tags=benchmark --label-filter=benchmark ./...

.PHONY: coverage
coverage: ## Display per-function and total coverage report (regenerates if stale)
	@cov_dir=$$(dirname -- "$(COVERPROFILE)"); \
	cov_file=$$(basename -- "$(COVERPROFILE)"); \
	if [ ! -f "$(COVERPROFILE)" ] || [ -n "$$(find . -path './.git' -prune -o -path './docs' -prune -o -path './pkg/l2/drivers' -prune -o -path './pkg/contrib/otel' -prune -o -type f \( -name '*.go' -o -name 'go.mod' -o -name 'go.sum' \) -newer "$(COVERPROFILE)" -print -quit)" ]; then \
		echo "Generating fresh $(COVERPROFILE)..." >&2; \
		mkdir -p -- "$$cov_dir"; \
		abs_cov_dir=$$(CDPATH= cd -- "$$cov_dir" && pwd); \
		rm -f -- "$(COVERPROFILE)"; \
		$(GINKGO) run --skip-package=pkg/l2/drivers,pkg/contrib/otel --output-dir="$$abs_cov_dir" --coverprofile="$$cov_file" ./...; \
	fi
	$(GO) tool cover -func="$(COVERPROFILE)"
	@cov_dir=$$(dirname -- "$(COVERPROFILE)"); \
	cov_file=$$(basename -- "$(COVERPROFILE)"); \
	for mod in $(SUBMODULES); do \
		if [[ "$(COVERPROFILE)" == */* ]]; then \
			mkdir -p -- "$$cov_dir"; \
			abs_cov_dir=$$(CDPATH= cd -- "$$cov_dir" && pwd); \
			slug="$${mod//\//_}"; \
			mod_out_dir="$$abs_cov_dir"; \
			mod_cov_file="$${slug}-$${cov_file}"; \
			mod_cov="$${abs_cov_dir%/}/$${mod_cov_file}"; \
			mod_cov_arg="$$mod_cov"; \
		else \
			mod_out_dir="."; \
			mod_cov_file="$$cov_file"; \
			mod_cov="$$mod/$$cov_file"; \
			mod_cov_arg="$$cov_file"; \
		fi; \
		if [ ! -f "$$mod_cov" ] || [ -n "$$(find "$$mod" -type f \( -name '*.go' -o -name 'go.mod' -o -name 'go.sum' \) -newer "$$mod_cov" -print -quit)" ]; then \
			echo "Generating fresh $$mod_cov..." >&2; \
			rm -f -- "$$mod_cov"; \
			(cd "$$mod" && $(GINKGO) run --output-dir="$$mod_out_dir" --coverprofile="$$mod_cov_file" ./...); \
		fi; \
		echo "" && echo "=== $$mod ==="; \
		(cd "$$mod" && $(GO) tool cover -func="$$mod_cov_arg"); \
	done

.PHONY: deps-outdated
deps-outdated: ## List direct go.mod dependencies with newer versions available
	@GOWORK=$(GOWORK_STANDALONE) $(GO) list -m -u -f '{{if and (not .Main) (not .Indirect) .Update}}{{.Path}}: {{.Version}} -> {{.Update.Version}}{{end}}' all
