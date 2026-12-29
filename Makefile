SHELL := bash
.SHELLFLAGS := -euo pipefail -c
.DEFAULT_GOAL := help

PNPM ?= pnpm
BUF ?= buf
GO ?= go
CARGO ?= cargo
UV ?= uv
PYTHON ?= python3
RUFF ?= ruff
SHELLCHECK ?= shellcheck
SHFMT ?= shfmt
ACTIONLINT ?= actionlint
GOVULNCHECK ?= govulncheck
# The Temporaless release the workflows surface wraps (verified by scripts/check_versions.py).
TEMPORALESS_COMMIT ?= 136fdf5b5fb5ec9fc30f1e58b3fd42445b123201

.PHONY: help help-all fmt fmt-check lint test validate build generate release

help: ## One-screen help (make help-all for every target)
	@grep -hE '^(fmt|fmt-check|lint|test|validate|build|generate|release):.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  make %-12s %s\n", $$1, $$2}'
	@echo ""
	@echo "Everything else: make help-all"

help-all: ## Every target with its description
	@grep -hE '^[a-zA-Z0-9_-]+:.*##' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  make %-24s %s\n", $$1, $$2}'

fmt: fmt-ts fmt-go fmt-python fmt-rust fmt-proto fmt-shell ## Rewrite formatting in place for every language

fmt-check: node_modules/.medallion-install-stamp ## Verify formatting without modifying files
	$(PNPM) exec biome format .
	test -z "$$(find go -type f -name '*.go' -exec gofmt -l {} +)"
	cd python && $(RUFF) format --check src tests
	cd rust && $(CARGO) fmt --all -- --check
	$(BUF) format proto --diff --exit-code
	$(SHFMT) -d -i 2 -ci scripts/*.sh scripts/release

test: test-version test-error-policy test-package-artifacts test-ts test-go test-python test-rust test-workflows ## Run the locked test suite (TS, Go, Python, Rust)

validate: lock-check version-check error-policy-check generated-check breaking-check lint test build check-examples artifact-check ## Run the full local gate; exactly what CI runs

build: build-ts build-go build-python build-rust ## Build all SDK packages

generate: error-policy-generate proto-bindings proto-descriptor ## Regenerate all schema-derived code

release: version-check error-policy-check ## Tag vVERSION and push from a clean pushed tree
	scripts/release

include make/tasks.mk
