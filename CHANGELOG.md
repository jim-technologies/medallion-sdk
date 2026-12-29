# Changelog

All notable changes to the Medallion SDK are documented in this file. Every
language SDK shares the repository-root `VERSION` and ships together from one
annotated `vX.Y.Z` tag.

## [Unreleased]

Nothing below has been tagged. `VERSION` 0.4.0 names the release that ships
all of it: the `[0.4.0]` heading dated 2026-10-24 was preparation for a tag
the contract release check refused, so its entries are unreleased too.

### Added

- Add `typescript/README.md` (matching `go/README.md`, `python/README.md`, and
  `rust/README.md`) and a concise root `llms.txt` reference.
- Add CNCF CloudEvents v1.0 publisher to the Rust SDK (`CloudEventsPublisher`,
  `CloudEvent`, `MedallionClient::cloudevents`, `validate_cloudevent`,
  `parse_cloudevent_json`, `to_cloudevent_json`, `stable_idempotency_key`, and
  `cloudevents_table_columns`), completing 4-language parity across TypeScript,
  Python, Go, and Rust with fail-closed scope isolation, client-side secret
  hygiene, W3C `traceparent` validation/forwarding, and deterministic UUIDv5
  batch idempotency keys.

### Removed

- Remove the working-tree credential scanner from validation and dependency audits.

- **Breaking:** remove the deprecated `medallion.connect.v1` CDC/audit surface
  from every language: the `connect`, `cdc` and `audit` clients, their types
  and exports, the generated Connect bindings, the connector default in client
  options, and the CDC/audit examples and tests. This SDK change does not
  disable those RPCs on the server, and `v0.3.1` keeps its clients. The seven
  ingest RPCs, tables, workspace authentication, retries and workflows are
  unchanged.
- The `GOTOOLCHAIN=go1.27.2+auto` Flox variable, which downloaded that
  toolchain at run time on top of a Flox Go 1.26.4 bootstrap.

### Changed

- Relocate the TypeScript SDK sources, tests, configs, and build outputs under
  `typescript/` (`typescript/src/`, `typescript/tests/`,
  `typescript/tsconfig*.json`, `typescript/tsup.config.ts`,
  `typescript/vitest.config.ts`, `typescript/dist/`) for a uniform 4-language
  layout (`go/`, `python/`, `rust/`, `typescript/`), keeping root `package.json`
  as a backward-compatible Git-install entrypoint.
- `make validate` starts with `scripts/check-dep-tools`, the dependency-tool
  check the Medallion repositories share byte for byte: pnpm, uv and Go
  modules are the only dependency managers, every lock is checked, pnpm and
  uv take only releases at least a day old, every pnpm exclusion is one dated
  `name@version`, and no review date on a hold or exception has passed. It
  reads every tracked text file but prose and lockfiles.
  `scripts/dep-tools-allow.tsv` names the two install checks that drive pip
  and npm on purpose and the README check of the npm command with its test.
  The table example's docstring adds the polars extra with `uv add`, as the
  Python README does. `package.json` names pnpm 12.9.0
  in `devEngines` with `onFail: error`, and `prepare` runs `node --run build`,
  so a Git install builds without npm.
- pnpm installs, frozen ones included, refuse a version published with weaker
  trust evidence than an earlier release and Git or tarball sources that only
  a transitive dependency names (`trustPolicy: no-downgrade`,
  `blockExoticSubdeps`). The PostCSS 8.5.31 release-age exclusion is gone;
  that release is past the one-day gate.
- `python/pyproject.toml` requires uv 0.13.10 or newer and resolves only
  releases at least a day old (`exclude-newer = "1 day"`), which the lock
  records.
- `make audit` runs Flox's govulncheck 1.10.0 instead of downloading one with
  `go run`, and audits Python with `uv audit`: the locked graph with every
  extra (the pip-audit run covered only the base dependencies) and, as a
  PEP 723 script, the pinned hatchling build backend.
- `make git-install-check` also adds the exact tree to a fresh uv project with
  `uv add`, the Python install path the README documents.
- Dependency currency: the TypeScript development toolchain moves to Biome
  2.6.6, Vitest 5.1.0 and `@types/node` 26.6.6; the Python lock moves to
  Polars 2.1.0, PyArrow 26.0.1 and OpenTelemetry API 1.45.2, and the build
  backend is hatchling 1.33.0. The published dependency floors are unchanged.
- Move the checksummed Connect contract export and its projection to
  `archive/connect-v1` as historical evidence. `make contract-check` still
  verifies it, and its error registry still generates the shared transport
  error policy, but it does not attest `medallion.ingest.v1`: the release check
  now refuses every tag until an immutable producer-issued ingest attestation
  and a reviewed verifier for it exist.
- `make breaking-check` exempts the deletion of exactly the two removed proto
  files, `medallion/connect/v1/connect.proto` and the `buf/validate` shim only
  it imported, each matched by the content hash `main` carried, so the
  exemption expires once `main` carries the removal.
  `make ingest-breaking-check` also compares the retained ingest contract with
  the fixed pre-removal commit, a baseline that does not move with `main`.
- Authenticate the shared public-surface scanner and self-test by their exact
  published paths and checksums during Git-install artifact verification;
  modified policy bytes, copies at other paths and unrelated private
  references remain refused.
- Toolchain currency: Flox installs Go 1.27.4 from an immutable Nixpkgs
  flake, because the catalog's `go_1_27` stops at 1.27.3; the version check
  holds the locked release equal to `go.mod`'s `go` directive, now 1.27.4, and
  requires `GOTOOLCHAIN=local`. Flox pins Node.js 26.13.1, pnpm 12.9.0, Python
  3.14.10, uv 0.13.10 (Flox's own build), buf 1.75.0, ruff 0.17.4 and
  govulncheck 1.10.0, and resolves protoc 36.2; pnpm 12.23.0 is parked until
  the catalog offers it. The environment now targets aarch64-darwin,
  aarch64-linux and x86_64-linux, the systems the catalog builds current
  toolchains for; Intel macOS developers use their language-native
  toolchains. Public CI and audit use the SHA-pinned Flox 2.7.0 installer.
- Dependency currency: the TypeScript SDK pins invariantprotocol v0.16.8
  (commit `79ead872`) with `@bufbuild/protobuf` 2.16.0 and
  `@opentelemetry/api` 1.10.0; Biome 2.6.2,
  tsup 9.0.0, Vitest 5.0.5 and `@types/node` 26.6.5; the PostCSS override moves
  to 8.5.31. Go moves to OpenTelemetry 1.47.0. The Python `polars` extra
  accepts Polars 2 and PyArrow 26 (`polars>=1.20,<3`, `pyarrow>=19,<27`), the
  lock moves to Polars 2.0.0, PyArrow 26.0.0, OpenTelemetry API 1.45.1 and
  protovalidate 2.1.0, and the build backend is hatchling 1.32.4. Generated
  bindings are refreshed for protoc 36.2. Temporaless stays pinned at v0.12.2.
- The locked Python graph holds `protobuf-py` below 0.7: the pinned
  Temporaless v0.12.2 runs on `connectrpc` 0.12.1, which fails to import with
  `protobuf-py` 0.7.0.
- The examples lint names `medallion` as the first-party package, which ruff
  0.17 no longer infers for the repository-root `examples/` tree.
- Biome 2.6 formats Markdown and YAML; both stay outside Biome so the
  documentation layout and the pnpm-written lockfile are left as authored.
- Pin `source-map-js` 1.2.2 in the locked build graph to address
  GHSA-68fv-2mgg-jv7q without suppressing the dependency audit.
- Go builds require the current 1.27.2 security patch. Public CI and audit
  use the same SHA-pinned Flox 2.6.0 installer.
- Dependency currency: the TypeScript SDK pins invariantprotocol v0.16.5
  (commit `c646cd03`) and moves `@bufbuild/protobuf` to 2.15.0, the release
  invariantprotocol now requires, so one copy is installed; the workflows
  extra pins Temporaless v0.12.2 (commit `136fdf5b`), which moves the Python
  lock to `connectrpc` 0.12.1 and protobuf 7.36.2. The `temporaless.v1`
  storage contract the factory wraps is unchanged between the two Temporaless
  releases: `temporaless.proto` differs only by `buf format` layout, and the
  new `RunInspectionService` lives in its own `inspection.proto`.
- Take the fleet `MAKEFILE-CONTRACT.md` text shared by every public
  jim-technologies repository: `make release` creates and pushes the annotated
  `v<VERSION>` tag after the same guards everywhere, and `run` and `deploy`
  are not part of a framework's contract.
- Removed the `.ci/node-26` Flox environment: CI never activated it, and the
  root environment already runs Node 26, the `engines.node` floor.
  `make version-check` now requires the root environment's Node to equal that
  floor, so the one gate always tests the oldest supported Node.
- `make release` publishes instead of refusing: after its guards (the
  immutable contract attestation, a clean tree, `HEAD` pushed to
  `origin/main`, every version mirror and the first CHANGELOG release heading
  equal to `VERSION`, the tag absent locally and on origin) it creates and
  pushes the annotated `vVERSION` tag, the repository's one distribution. The
  logic lives in `scripts/release`, and the release-tag gate now also requires
  the CHANGELOG release heading.
- Removed the fail-closed `make release` stub and `make run`, whose import
  smoke of the ESM bundle now runs in `make build-ts` inside the gate. The
  multi-line recipes of `contract-release-gate`, `check-examples`, `lint-go`,
  and `audit-python` moved to `scripts/`, so every Makefile target names one
  tool or one script.
- Point the README install commands at `v0.3.1`, the newest release tag; they
  named `v0.3.0`, which was never tagged. `make version-check` now fails when
  an install command names a tag this repository does not have, and CI checks
  out full history so tags and `main` are present offline. The changelog gains
  the `0.3.1` section that tag shipped with.
- Pace query polling instead of issuing up to 1,000 back-to-back
  `GetQueryResults` requests: `tables.query()` in TypeScript and Python waits
  the client's retry backoff between polls (200 ms doubling to 2 s by default,
  whether or not retries are enabled), and a `Retry-After` on a running answer
  replaces that wait, capped at 30 s. Cancellation (`signal`,
  `cancellation_event`) interrupts the wait. TypeScript low-level pollers get
  the same pacing from `client.ingest.waitBeforeQueryPoll()`, and the Go
  quickstart paces its caller-side loop the same way.
- Stop bundling Python's `buf.validate` namespace. The SDK and its pinned
  Temporaless dependency use the same official Buf Python and typing wheels,
  pinned by URL and SHA256. The obsolete `MEDALLION_TEMPORALESS_INCOMPATIBLE`
  collision workaround is removed.
- Restore workflows to the ordinary `make validate` suite. The tests live
  under `python/tests`; clean-wheel checks exercise both new-package install
  orders, single shared-schema ownership, uninstall/reinstall, and the
  supported legacy upgrade path. Dependency installation may need network
  access; workflow calls use local fixtures. Deployed tests remain opt-in.
- Upgrading an environment with older SDK or Temporaless wheels requires a
  fresh environment or uninstalling all previous `buf.validate` owners before
  installing the new versions. Ordinary pip upgrades can otherwise remove
  the new shared files; the Python README documents the migration.
- Python auditing installs the hash-locked runtime in an isolated environment
  and audits its package metadata, including the direct Buf wheels. It refuses
  a report missing any installed dependency; the advisory source and strict
  failure policy remain unchanged.
- Expose Medallion as a durable-execution backend through `medallion.workflows`
  (Python): `store()` and `query_store()` return Temporaless's own
  `ConnectStore` / `ConnectQueryStore` pointed at the configured Medallion
  endpoint, with the client's credential and immutable workspace attached as
  request headers by a ConnectRPC interceptor that caller interceptors cannot
  displace. No storage client is reimplemented here and none of the
  `temporaless.v1` RPCs are restated. `capabilities()` surfaces the
  `GetStoreCapabilities` handshake and `require_capabilities()` turns a backend
  without atomic create-if-absent into a startup error. Ships as the
  `medallion[workflows]` extra, pinning Temporaless v0.12.2 by immutable
  commit; `scripts/check_versions.py` holds that pin across every file naming
  it inside the gate, and the included `make test-workflows` target runs the suite
  against a built wheel so a drifting upstream contract fails it. No operator
  client is shipped: `PutEvent`, the bounded deletions, and `Sweep` are
  enumerated in `OPERATOR_METHODS` and stay behind a separate operator
  credential and the server's per-method authorization. TypeScript parity
  waits for a real consumer; Go documents the ten-line interceptor instead of
  taking a dependency that would triple every Go consumer's module graph.
- Re-pin the `medallion.ingest.v1` surface from the provisional datasets
  sketch of 0.3.1 to the released upstream contract: `CreateTable`,
  `GetTable`, `ListTables`, `UpdateTable`, `AppendRows` (the insertAll analog
  with per-row `insert_id` passthrough, `skip_invalid_rows`, and per-row error
  surfacing), and `RunQuery`/`GetQueryResults` (the synchronous-first
  jobs.query analog with transparent poll-and-paginate). Queries pass one
  statement through verbatim in the declared ClickHouse SQL dialect; workspace
  identity comes only from the verified transport, and every write carries a
  batch idempotency key sent as both the Stripe-style `Idempotency-Key` header
  and the contract's `request_id` field. `proto/README.md` records the pin and
  the three deliberate deviations from upstream.
- Name the resource a TABLE, not a dataset, the way the contract does: a
  workspace already plays BigQuery's dataset role, so the resource one level
  down is a table with a declared schema (`BOOL`, `INT64`, `FLOAT64`,
  `STRING`, `BYTES`, `TIMESTAMP`, `DATE`, `JSON`), a `TIMESTAMP` time column,
  and an optional sort key. Schema evolution is additive only: `UpdateTable`
  takes the full desired schema and may only append new nullable columns.
- Ship the surface in all three languages: TypeScript `client.tables` and the
  low-level `client.ingest` with an async row iterator that never exposes page
  tokens; Python `client.tables` with the dataframe-first layer
  (polars/pyarrow appends, `to_polars()` collection, `medallion[polars]`
  extra); Go generated bindings with a deliberately thin `client.Ingest`.
  Runnable quickstarts land in `examples/` for every language, and live tests
  stay opt-in behind the `MEDALLION_SMOKE_*` environment
  (`MEDALLION_SMOKE_INGEST_TABLE` selects the target table).

### Fixed

- The README no longer offers a `pnpm add` Git install:
  pnpm 12's defaults refuse it, because the package builds `dist/` in a Git
  `prepare` script and depends on invariantprotocol from Git. It names npm,
  which `make git-install-check` exercises, until the package installs from
  Git prebuilt.
- Python rejects non-integer retry counts when constructing `RetryConfig`,
  using `MEDALLION_INVALID_OPTIONS` instead of a later raw `TypeError` during
  an otherwise valid table read or idempotent request.
- Fresh Python `workflows` installations carry compatibility bounds for
  ConnectRPC and protobuf-py matching the pinned generated client. The gate
  now exercises workflow handshakes from an unseeded wheel installation.
- Flox selects its declared Python interpreter for uv and disables managed
  interpreter downloads, keeping local and CI wheel checks on that toolchain.

## [0.3.1] - 2026-08-29

Versions 0.2.0 and 0.3.0 were never tagged; their changes ship here.

- Add the `medallion.ingest.v1` tabular surface as the SDK's main act:
  dataset create/get/list, `Append` (the insertAll analog with per-row
  `insert_id` passthrough and per-row error surfacing), and
  `Query`/`GetQueryResults` (the synchronous-first jobs.query analog with
  transparent poll-and-paginate). Queries pass one statement through verbatim
  in the declared ClickHouse SQL dialect; workspace identity rides only in
  request headers, and appends and dataset creation carry an automatic
  Stripe-style `Idempotency-Key` header for whole-batch replay protection.
  The vendored ingest proto awaits its first sanitized upstream export; the
  pin is recorded as pending in `proto/README.md`.
- Ship the surface in all three languages: TypeScript `client.datasets` and
  the low-level `client.ingest` with an async row iterator that never exposes
  page tokens; Python `client.datasets` with the dataframe-first layer
  (polars/pyarrow appends, `to_polars()` collection, `medallion[polars]`
  extra); Go generated bindings with a deliberately thin `client.Ingest`.
  Runnable quickstarts land in `examples/` for every language, and live tests
  stay opt-in behind the `MEDALLION_SMOKE_*` environment.
- Deprecate the `medallion.connect.v1` CDC/audit publish surface. The four
  publish/list RPCs and their clients keep working unchanged; the README is
  rewritten around getting data into and out of Medallion through datasets.
- Replace the SDK-specific public-surface script with the shared guard every
  public jim-technologies repository runs. It scans tracked content, tracked
  paths, and the commit messages a push would publish; exceptions live in
  `.public-surface-allow` and this repository's extra denials, including the
  scope names retired from the v1 contract, in `.public-surface-deny`.
- Enforce the buf conventions in the gate: comment linting on public RPCs,
  messages, and fields, breaking-change detection against the `main` baseline
  inside `make validate`, and Buf pinned in the Flox manifest instead of npm.
- Adopt the jim-technologies open-source Makefile contract
  (`MAKEFILE-CONTRACT.md`): the gate verb is `make validate`, formatting is
  `make fmt`, schema regeneration is `make generate`, and `make release` is a
  fail-closed stub while distribution stays git-install based.
- Narrow the SDK to the four customer-ingestion RPCs and vendor a sanitized,
  attested external-ingestion contract with offline drift checks.
- Scope ingestion credentials to an immutable workspace selected at client
  construction.

## [0.1.1] - 2026-07-18

- Fix release validation for the unified root tag.

## [0.1.0] - 2026-07-17

- First unified release: TypeScript, Go, and Python SDKs ship together from
  one root tag with lockstep versions.
