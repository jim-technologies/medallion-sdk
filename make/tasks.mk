.PHONY: install dep-tools lock-check version-check version-set \
        error-policy-generate error-policy-check \
        generated-check breaking-check artifact-check \
        git-install-check public-surface check-examples \
        test-version test-error-policy test-package-artifacts test-ts test-go test-python test-rust test-workflows test-deployed \
        build-ts build-go build-python build-rust \
        lint lint-ts lint-go lint-python lint-rust lint-proto lint-shell lint-workflows \
        fmt-ts fmt-go fmt-python fmt-rust fmt-proto fmt-shell \
        audit audit-node audit-go audit-python audit-rust secret-check deps \
        proto-bindings proto-descriptor clean

node_modules/.medallion-install-stamp: package.json pnpm-lock.yaml pnpm-workspace.yaml
	$(PNPM) install --frozen-lockfile
	@touch $@

install: ## Install development dependencies for all languages
	$(PNPM) install --frozen-lockfile
	$(GO) mod download
	cd python && $(UV) sync --locked
	cd rust && $(CARGO) fetch --locked

dep-tools: ## Enforce dependency-tool policy (pnpm, uv, Go modules, Cargo only)
	scripts/check-dep-tools

lock-check: node_modules/.medallion-install-stamp ## Verify all language dependency locks are synchronized
	$(GO) mod tidy -diff
	cd python && $(UV) lock --check
	cd rust && $(CARGO) metadata --locked --format-version=1 >/dev/null

version-check: ## Verify every language SDK uses the root VERSION
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/check_versions.py

version-set: ## Synchronize every SDK version (usage: make version-set VERSION=X.Y.Z)
	@test -n "$(VERSION)" || { echo "VERSION is required"; exit 2; }
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/set_version.py "$(VERSION)"

error-policy-generate: ## Regenerate error policy bindings for TypeScript, Go, Python, and Rust
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_error_policy.py --generate

error-policy-check: ## Verify error policy bindings match proto/error-reasons.json
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_error_policy.py --check

generated-check: error-policy-check node_modules/.medallion-install-stamp ## Verify generated protobuf bindings and descriptors have no drift
	scripts/check_generated.sh

breaking-check: ## Verify protobuf contracts stay backward-compatible with main
	scripts/check_proto_breaking.sh

artifact-check: build ## Verify Git-install package payloads and bundled license coverage
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/check_package_artifacts.py

git-install-check: ## Install every SDK from the exact tree by SHA and root tag
	scripts/check_git_installs.sh

public-surface: secret-check ## Guard the public surface and run a credential scan
	scripts/public-surface-check
	scripts/public-surface-check-test

check-examples: build ## Check runnable TypeScript, Go, Python, and Rust quickstart examples
	scripts/check_examples.sh

test-version: ## Test version synchronization and release-tag guardrails
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/test_versions.py

test-error-policy: ## Test error-policy generator and drift detection
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/test_error_policy_generator.py

test-package-artifacts: ## Test package-artifact compatibility helpers
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/test_package_artifacts.py
	node --test scripts/test_third_party_licenses.mjs

test-ts: node_modules/.medallion-install-stamp ## Run TypeScript tests
	$(PNPM) test

test-go: ## Run Go tests
	$(GO) test ./go/...

test-python: ## Run Python tests
	cd python && $(UV) run --locked python -m unittest discover tests

test-rust: ## Run Rust tests
	cd rust && $(CARGO) test --locked

test-workflows: build-python ## Test clean-wheel workflows against locked dependencies
	TEMPORALESS_COMMIT=$(TEMPORALESS_COMMIT) scripts/run_workflows_tests.sh

test-deployed: node_modules/.medallion-install-stamp ## Run opt-in deployed smoke test against a locked-down workspace
	$(PNPM) test:deployed

build-ts: node_modules/.medallion-install-stamp ## Build JS/TS declarations and import-smoke the ESM bundle
	$(PNPM) build
	node --input-type=module -e 'import("./dist/index.js").then((m) => { if (!m.MedallionClient) throw new Error("missing MedallionClient export"); })'

build-go: ## Compile Go packages
	$(GO) build ./go/...

build-python: ## Build the Python package from the git subdirectory
	cd python && $(UV) build

build-rust: ## Compile the Rust SDK crate
	cd rust && $(CARGO) build --locked --all-targets

lint: lint-ts lint-go lint-python lint-rust lint-proto lint-shell lint-workflows ## Run all format, lint, type, schema, shell, and workflow checks

lint-ts: node_modules/.medallion-install-stamp ## Type-check, lint, and format-check TypeScript and JSON
	$(PNPM) lint

lint-go: ## Format-check and vet Go code
	scripts/lint_go.sh

lint-python: ## Lint, format-check, and byte-compile authored Python code
	cd python && $(RUFF) check src tests
	cd python && $(RUFF) format --check src tests
	cd python && $(UV) run --locked python -m compileall -q src tests

lint-rust: ## Format-check and clippy-lint Rust code
	cd rust && $(CARGO) fmt --all -- --check
	cd rust && $(CARGO) clippy --locked --all-targets -- -D warnings

lint-proto: ## Lint and format-check vendored protobuf contracts
	$(BUF) lint
	$(BUF) format proto --diff --exit-code

lint-shell: ## Lint and format-check repository shell scripts
	$(SHELLCHECK) scripts/*.sh scripts/release scripts/check-dep-tools
	$(SHFMT) -d -i 2 -ci scripts/*.sh scripts/release

lint-workflows: ## Validate GitHub Actions syntax and expressions
	$(ACTIONLINT) .github/workflows/*.yml

fmt-ts: node_modules/.medallion-install-stamp ## Format TypeScript and JSON
	$(PNPM) format

fmt-go: ## Format Go code
	find go -type f -name '*.go' -exec gofmt -w {} +

fmt-python: ## Apply safe Python lint fixes and formatting
	cd python && $(RUFF) check --fix src tests
	cd python && $(RUFF) format src tests

fmt-rust: ## Format Rust code
	cd rust && $(CARGO) fmt --all

fmt-proto: ## Format vendored protobuf contracts
	$(BUF) format proto --write

fmt-shell: ## Format repository shell scripts
	$(SHFMT) -w -i 2 -ci scripts/*.sh scripts/release

audit: audit-node audit-go audit-python audit-rust secret-check ## Scan dependencies and tree for known vulnerabilities and secrets

audit-node: node_modules/.medallion-install-stamp ## Audit locked JavaScript dependency graph
	$(PNPM) audit --audit-level=low

audit-go: ## Audit Go packages and tests against the vulnerability database
	$(GOVULNCHECK) -test ./...

audit-python: ## Audit locked Python graph and build backend
	scripts/audit_python.sh

audit-rust: ## Audit locked Rust dependency graph against RustSec advisories and sources
	cd rust && cargo deny --locked check advisories sources

secret-check: ## Scan working tree for committed credentials and tokens
	$(GITLEAKS) dir . --no-banner --redact

deps: ## Refresh dependencies within declared compatibility ranges
	$(PNPM) update
	GOFLAGS=-mod=mod $(GO) get -u ./go/...
	GOFLAGS=-mod=mod $(GO) mod tidy
	cd python && $(UV) lock --upgrade
	cd rust && $(CARGO) update

proto-bindings: ## Regenerate public Go and Python ingest protobuf bindings
	$(BUF) generate proto --template buf.gen.yaml --path proto/medallion/ingest/v1/ingest.proto
	$(BUF) build proto --path proto/medallion/ingest/v1/ingest.proto --exclude-source-info --as-file-descriptor-set -o proto/ingest-v1.descriptor.binpb

proto-descriptor: node_modules/.medallion-install-stamp ## Regenerate TypeScript invariantprotocol descriptors
	node scripts/embed-ingest-descriptor.mjs

clean: ## Remove generated build outputs and caches
	$(PNPM) clean
	rm -rf coverage.out go/coverage.out .ruff_cache python/dist python/.pytest_cache python/.ruff_cache rust/target
	find python -type d \( -name '__pycache__' -o -name '*.egg-info' \) -prune -exec rm -rf {} +
