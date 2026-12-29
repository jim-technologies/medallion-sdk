# Contributing

This is a public SDK repository. Keep contributions free of secrets, private repository references, and internal deployment details.

## Development

```sh
flox activate -- make install
flox activate -- make validate
flox activate -- make audit
```

Consumers do not need Flox. Flox is the sole contributor and CI toolchain
bootstrap; do not add language setup actions or host-installed quality tools.
CI runs exactly `flox activate -- make validate`, and a weekly secretless
workflow runs `flox activate -- make audit`; every toolchain comes from
`.flox/env/manifest.toml`. On a release tag the same
gate additionally requires the immutable ingest contract attestation, the
annotated-tag checks, and a CHANGELOG whose first release heading is the
tagged version.

`make validate` uses locked dependencies and local test services. It includes
the durable-execution suite in the editable environment and against a clean
built wheel, with installation-order and shared-schema ownership checks.
Dependency installation can need network access; tests never need a deployed
service. The deployed tier stays opt-in and is never run by CI:

- `make test-deployed`, the deployed smoke test. Invoke it from a maintainer
  machine with caller-supplied `MEDALLION_SMOKE_*` environment variables;
  `scripts/check_smoke_env.sh` verifies the set is complete.

## Versions and Releases

All language SDKs use the repository-root `VERSION` and ship together from one
plain `vX.Y.Z` tag. Never create language-prefixed tags such as `go/vX.Y.Z`.
Prepare a future lockstep version and verify it with:

```sh
flox activate -- make version-set VERSION=X.Y.Z
flox activate -- make version-check
```

`VERSION` names the next release and stays untagged until it ships, so the
README install commands name the newest tag that exists instead;
`make version-check` fails when they name a tag this repository does not have.

`make release` publishes a release the one way this repository is
distributed: the annotated root tag. From a maintainer's machine it refuses
unless the immutable ingest contract attestation passes, the tree is clean
(untracked files included), `HEAD` is pushed to `origin/main`, every version
mirror equals `VERSION`, the first CHANGELOG release heading is `VERSION` with
nothing left under `[Unreleased]`, and the tag is absent locally and on origin;
then it creates `vVERSION`, pushes it, and exits 0. Nothing goes to npm, PyPI,
or a Go module registry beyond what the Git tag serves.
`scripts/test_versions.py` exercises those guards against a fixture repository
with a local origin.

The synchronizer updates the TypeScript, Python, and Rust package metadata and
lockfiles together. Go derives the same version from the root Git tag.
Before a v2 or later release, migrate the Go module and imports to the required
`/vN` semantic import path and update the version guard in the same change.

## Scope

Every language implementation supports the same bounded customer surfaces:

- `medallion.ingest.v1` — the tabular tables surface: table
  create/get/list/update, idempotent batch appends, and read-back SQL queries
  in the declared ClickHouse dialect. Its clients and wrappers must contain
  exactly `CreateTable`, `GetTable`, `ListTables`, `UpdateTable`,
  `AppendRows`, `RunQuery`, and `GetQueryResults`.
- `temporaless.v1` — the durable-execution storage backend, exposed only as a
  workspace-bound factory over Temporaless's own `ConnectStore` and
  `ConnectQueryStore`. Do not write a storage client here, and do not restate,
  subset, or re-export the `RecordStoreService` / `RecordQueryService` RPCs.
  The pinned release is recorded in `medallion.workflows` and held there by
  `scripts/check_versions.py` inside the gate; the
  `make test-workflows` integration fails when the installed contract drifts from
  it. This SDK ships no operator client: `PutEvent`, the
  bounded deletions, and `Sweep` stay behind a separately provisioned operator
  credential and the server's per-method authorization.

Do not add a generic RPC dispatcher, connector provisioning, platform
administration, first-party application APIs, actions, secrets, an ORM or
query builder over the SQL passthrough, an Iceberg client wrapper, a
reimplementation of a wrapped upstream contract, or object-storage APIs to
this repository.

When vendored proto contracts change, regenerate the language bindings and
TypeScript descriptors:

```sh
flox activate -- make generate generated-check
```

`make validate` also runs breaking-change detection against the `main`
baseline (`make breaking-check`). The published packages are version-suffixed
(`medallion.ingest.v1`); a breaking major ships as a new package, never an
in-place edit of an existing one.

The vendored ingest proto stays wire-identical to the released upstream
contract, apart from the deviations documented in
[`proto/README.md`](../proto/README.md).

## Public Surface Review

Public docs, examples, package metadata, vendored proto comments, and tests must
not include private repository references, internal deployment topology, real
private hostnames, secrets, or private customer details. Package artifact
boundaries are enforced by `python3 scripts/check_package_artifacts.py`
(`make artifact-check`).

## Checks

Before opening a change, run:

```sh
flox activate -- make fmt
flox activate -- make validate
flox activate -- make audit
```

The TypeScript CommonJS build generates `typescript/dist/THIRD_PARTY_LICENSES.txt` from
the exact package inputs in the esbuild metafile. The artifact check compares
that file to a fresh inventory and rejects missing, extra, or stale bundled
package entries. When JavaScript dependencies or bundling rules change, review
the generated inventory as part of `flox activate -- make artifact-check`; do
not maintain its package list by hand.

## Release Checklist

To publish the one root `vX.Y.Z` release tag:

1. Run `flox activate -- make version-set VERSION=X.Y.Z` and review every
   version mirror.
2. Regenerate protocol bindings and descriptors with
   `flox activate -- make generate`.
3. Run `flox activate -- make validate`, including clean-wheel workflows and
   Rust unit/integration tests.
4. Run `flox activate -- make git-install-check`; this installs the exact tree
   by both full commit SHA and the synthetic root release tag in clean Go,
   Python, and TypeScript consumers.
5. Run `flox activate -- make audit` to scan the locked Node, Go, Python, and
   Rust dependencies (`cargo deny`) and the source tree.
6. Rename `## [Unreleased]` in `CHANGELOG.md` to `## [X.Y.Z] - YYYY-MM-DD`;
   an empty `## [Unreleased]` may stay above it. Delete any note saying the
   section is untagged, and merge successive bumps of the same dependency or
   toolchain into one entry naming the versions that ship.
7. Confirm the tree contains no secrets or unrelated generated output, commit
   it, and push it.
8. Run `flox activate -- make release`. It creates and pushes exactly one
   annotated root tag, `vX.Y.Z`, on that reviewed commit. Never create
   language-prefixed tags, and do not publish to npm, PyPI, crates.io, or
   another language registry.
9. In the next commit, move the README install commands to `vX.Y.Z`.
