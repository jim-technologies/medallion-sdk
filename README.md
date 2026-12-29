# Medallion SDK

This repository is the server-side customer SDK for getting data into and out
of Medallion. Its main surface is `medallion.ingest.v1.MedallionIngestService`:
declared tables, idempotent batch appends, and read-back SQL queries in the
declared ClickHouse dialect. The shapes follow the widely understood BigQuery
analogs — append is the insertAll analog, and queries are the modernized,
synchronous-first jobs.query analog with transparent poll-and-paginate.

The stable ingest v1 surface is exactly:
- `CreateTable`
- `GetTable`
- `ListTables`
- `UpdateTable`
- `AppendRows`
- `RunQuery`
- `GetQueryResults`

The resource is a TABLE, not a dataset: a workspace already plays the role
BigQuery gives a dataset, so the resource one level down is a table.

Medallion is also a durable-execution backend: `medallion.workflows` hands a
Temporaless workflow runtime a storage client bound to your workspace. See
[Durable execution](#durable-execution).

## Boundaries

- **Server-side only.** Customer code must run on a trusted server. Never put
  a Medallion API key in a browser, mobile application, or shipped client
  bundle. This matters most on the durable-execution surface, which can
  **delete runs**: a leaked key there destroys workflow history, not just
  reads it.
- **Not an ORM and not a query builder.** SQL passes through verbatim as the
  declared ClickHouse SQL; the SDK never rewrites, parameterizes, or
  dialect-translates a statement.
- **No Iceberg client wrapper.** A future read-only Iceberg catalog door is
  served by standard clients such as PyIceberg, not by this SDK.
- **No hand-rolled storage client.** The durable-execution surface hands back
  Temporaless's own `ConnectStore` / `ConnectQueryStore`. This SDK does not
  reimplement, subset, or restate the `temporaless.v1` storage RPCs.
- The SDK does not create credentials or workspaces, and it is not an
  administration, storage, provider, OAuth, or provisioning client.

## Install from Git

All language SDKs use the repository-root [`VERSION`](./VERSION) and the same
Git tag. They are installed from Git only; this project is not published to
npm, PyPI, or another language registry.

Release tags use `vX.Y.Z` and must match `VERSION` for TypeScript, Go, Python,
and Rust. Repository development is pinned to Node.js 26.13.1, Python 3.14.10,
Go 1.27.4, Rust 1.99.1, pnpm 12.9.0, and invariantprotocol v0.16.8 (commit
`79ead8726b4d79ee7c024b85441daf6f46851830`).

```bash
npm install --allow-git=all 'git+https://github.com/jim-technologies/medallion-sdk.git#v0.3.1'
```

pnpm 12's defaults refuse this Git install: the package builds `typescript/dist/`
in a `prepare` script, and pnpm runs a Git dependency's build only when the
consumer's `allowBuilds` lists that exact source
(`ERR_PNPM_GIT_DEP_PREPARE_NOT_ALLOWED`), and its Git-hosted invariantprotocol
dependency trips `blockExoticSubdeps` (`ERR_PNPM_EXOTIC_SUBDEP`). Install with
npm until the TypeScript package installs from Git prebuilt.

Language-specific installation and reference guides live in
[`typescript/README.md`](./typescript/README.md),
[`go/README.md`](./go/README.md), [`python/README.md`](./python/README.md), and
[`rust/README.md`](./rust/README.md).
Pin a release tag or immutable commit rather than a branch.

Python consumers upgrading from versions that bundled `buf.validate` must
rebuild their virtual environment or uninstall every old schema owner first.
Follow the [Python migration instructions](./python/README.md) before upgrading;
an ordinary in-place pip upgrade can remove the shared dependency's files.

The install lines name the newest release tag, and only ever a tag that
exists (`make version-check` fails otherwise). `VERSION` names the next
release; the `[Unreleased]` section of [`CHANGELOG.md`](./CHANGELOG.md) lists
what `main` carries beyond the tag, including parts of the surface this README
documents, so pin a `main` commit to use those before that release is tagged.

## Configure one immutable workspace

One client represents exactly one credential/workspace combination. The
workspace ID is required at construction and must match
`^ws_[0-9a-hjkmnp-tv-z]{26}$`. To target another workspace, use a separately
bound credential and construct another client.

```ts
import { MedallionClient } from "@jimtech/medallion";

const medallion = new MedallionClient({
  baseUrl: "https://api.example.com",
  apiKey: process.env.MEDALLION_API_KEY!,
  workspaceId: process.env.MEDALLION_WORKSPACE_ID!,
  timeoutMs: 30_000,
});
```

The SDK sends the API key only as the canonical RFC 6648 header
`Medallion-Api-Key` and the configured workspace only as
`Medallion-Workspace-Id` (servers may also accept legacy `X-Medallion-API-Key`
/ `X-Medallion-Workspace-Id` during overlap; the SDK blocks caller override of
both canonical and legacy spellings). Response correlation IDs read canonical
`Request-Id` first, with `X-Request-Id` fallback. A bearer `accessToken` is
also supported for an authorized server-side flow; configure exactly one of
`apiKey` or `accessToken`. The SDK does not acquire or refresh tokens.
Workspace identity comes only from the verified transport on the ingest
surface: no ingest request body carries a workspace field.

The base URL must be the Medallion API HTTPS origin with no path, credentials,
query, or fragment. Plain HTTP is accepted only for explicit loopback
development. Canonical RPC paths are used directly; `/rpc`, REST aliases,
redirects, and fallback hosts are not used.

## Tables and appends

A table is one declared tabular collection in the configured workspace: an
ordered schema, a `TIMESTAMP` column carrying event time, and an optional sort
key. Column types are `BOOL`, `INT64`, `FLOAT64`, `STRING`, `BYTES`,
`TIMESTAMP`, `DATE`, and `JSON`. Declare a table, then append batches of JSON
rows:

```ts
await medallion.tables.create({
  tableId: "app_events",
  columns: [
    { name: "at", type: "TIMESTAMP" },
    { name: "level", type: "STRING" },
    { name: "message", type: "STRING", nullable: true },
  ],
  timeColumn: "at",
});

const appended = await medallion.tables.append(
  "app_events",
  [
    { at: "2026-08-29T01:00:00Z", level: "info", message: "service started" },
    { at: "2026-08-29T01:00:02Z", level: "warn", message: "cache is cold" },
  ],
  { insertIds: ["boot:1", "boot:2"] },
);

console.log(appended.acceptedRows, appended.idempotencyKey);
for (const rowError of appended.rowErrors) {
  console.error("rejected", rowError.index, rowError.message);
}
```

Every write carries a batch idempotency key, sent both as the Stripe-style
`Idempotency-Key` header and as the contract's `request_id` field. The SDK
generates one automatically and returns it; pass the same key back to replay
the exact batch safely after a crash or timeout, and the server absorbs the
replay without duplication and re-acknowledges the original counts. Reusing a
key with different content fails with the `IDEMPOTENCY_MISMATCH` reason.
Optional `insertIds` pass a per-row identifier through as each row's
`insert_id`; it correlates row errors and does not deduplicate rows.

Rows can also arrive as one pre-encoded Arrow IPC stream (`Uint8Array` in
TypeScript, `bytes`, a `pyarrow` table, or a `polars.DataFrame` in Python).
An append batch holds 1 through 50,000 rows and at most 16 MiB; per-row
failures are surfaced in `rowErrors` with the row's index and cause. By
default one invalid row rejects the whole batch; `skipInvalidRows` commits the
valid remainder instead.

Schema evolution is additive only. `update()` takes the FULL desired schema —
the existing columns repeated unchanged and in order, then the new columns,
which must be nullable. Resending the current schema is a no-op success, so
retries are safe:

```ts
await medallion.tables.update({
  tableId: "app_events",
  columns: [...existing, { name: "trace_id", type: "STRING", nullable: true }],
});
```

## Queries

`query()` runs one statement in the declared ClickHouse SQL dialect. The call
is synchronous first: if the server finishes within the request's synchronous
budget, rows come back immediately; otherwise the SDK transparently polls
`GetQueryResults` while the query state is `RUNNING`. Polls are paced by the
client's retry backoff — 200 ms doubling to 2 s by default, whether or not
retries are enabled — and a `Retry-After` on a running answer replaces that
wait, up to 30 s. Iterating the result walks every page — callers never touch
a page token.

```ts
const result = await medallion.tables.query(
  "SELECT level, count() AS events FROM app_events GROUP BY level",
  { serverTimeoutMs: 10_000 },
);

console.log(result.columns); // [{ name: "level", type: "STRING" }, ...]
for await (const row of result) {
  console.log(row.level, row.events);
}
```

`dryRun: true` validates the statement and reports the result schema without
executing it, and without a query resource name to poll. A query that ends in
the `FAILED` state raises the reported cause. Query results are
single-consumption; run the query again to re-read it.

Result rows arrive as JSON objects keyed by output column name. `INT64`
columns come back as a JSON number inside the IEEE-754 safe range and as a
decimal string outside it, so read them through a normalizer if the values can
be large.

## Durable execution

Medallion can be the durable backend for a [Temporaless](https://github.com/jim-technologies/temporaless)
workflow runtime. Temporaless already ships storage clients for the
`temporaless.v1` contract, so this SDK adds no storage client of its own — it
hands you Temporaless's, pointed at your Medallion endpoint with this client's
credential and workspace attached as request headers:

```python
medallion = MedallionClient(
    base_url=os.environ["MEDALLION_BASE_URL"],
    api_key=os.environ["MEDALLION_API_KEY"],
    workspace_id=os.environ["MEDALLION_WORKSPACE_ID"],
)

store = medallion.workflows.store()        # a temporaless ConnectStore
query = medallion.workflows.query_store()  # a temporaless ConnectQueryStore

await run(store, Options(workflow_id="greet", run_id="1"), request, Reply, greet)
```

Install the extra: `medallion[workflows]`, which pins Temporaless v0.12.2.
The workspace is bound at client construction and travels as a header; no
storage request body carries it. Caller-supplied ConnectRPC interceptors
(retry, tracing, logging) are forwarded and cannot displace those headers.

### Check capabilities before relying on them

A workflow runtime that coordinates claims or delivers events exactly once
depends on the backend being able to _atomically create if absent_. Ask
before trusting it:

```python
capabilities = await medallion.workflows.capabilities()
capabilities.supports_claims                  # atomic claim creation
capabilities.supports_atomic_event_delivery   # create-once DeliverEvent

# Or refuse to start at all:
await medallion.workflows.require_capabilities()
```

`require_capabilities()` raises `MEDALLION_STORE_CAPABILITY_UNAVAILABLE`
naming what was missing. A backend that reports
`EVENT_DELIVERY_CAPABILITY_NO_ATOMIC_CREATE` rejects delivery rather than
substituting a check-then-write, so **a runtime that needs claims or
exactly-once events must not be pointed at a backend that does not advertise
them.** Make this a startup check, not a discovery under concurrency.

### Least privilege

The storage contract is a privileged internal API, and the server authorizes
every method independently. This SDK ships **no operator client** and adds no
convenience for the operator-only RPCs — `PutEvent` (replace semantics), the
bounded deletions (`DeleteWorkflow`, `DeleteActivity`, `DeleteTimer`,
`DeleteEvent`, `DeleteRun`), and indexed retention (`Sweep`). They are
enumerated in `medallion.workflows.OPERATOR_METHODS` so you can assert on
them.

Those RPCs still exist as methods on the Temporaless objects returned here,
because these are Temporaless's own clients and subsetting them would mean
reimplementing the contract. The boundary is therefore the credential and the
server, not a hidden method: provision a **separate operator credential** for
retention and repair, and give workflow runtimes and event senders their own
least-privilege identities.

## Python first: dataframes in, dataframes out

Ingest users are data people, so the richest convenience layer ships in the
Python SDK (install the `medallion[polars]` extra):

```python
import polars as pl
from medallion import MedallionClient

client = MedallionClient(
    base_url=os.environ["MEDALLION_BASE_URL"],
    api_key=os.environ["MEDALLION_API_KEY"],
    workspace_id=os.environ["MEDALLION_WORKSPACE_ID"],
)

frame = pl.DataFrame({"level": ["info", "warn"], "count": [1, 2]})
client.tables.append("app_events", frame)  # rides as one Arrow IPC stream

frame = client.tables.query(
    "SELECT level, count() AS events FROM app_events GROUP BY level",
).to_polars()
```

TypeScript has full base parity (append, query, table management); its
dataframe conveniences follow when a real consumer needs them. Go and Rust ship
typed clients for the seven canonical `medallion.ingest.v1` RPCs.

## CNCF CloudEvents v1.0 publishing

All four SDKs include a CNCF CloudEvents v1.0 publisher (`CloudEventsPublisher`
in TypeScript, Python, and Rust; `NewCloudEventsPublisher` in Go) that
validates event attributes, rejects scope-spoofing attributes fail closed,
propagates W3C Trace Context (`traceparent`), enforces client-side secret
hygiene before any network I/O, and lands batches idempotently into a declared
Medallion table using canonical RFC 6648 transport headers and deterministic
UUIDv5 batch idempotency keys.

Rust quickstart ([`rust/README.md`](./rust/README.md)):

```rust
use medallion_sdk::{
    AuthCredential, CallOptions, ClientConfig, CloudEvent, CloudEventsOptions,
    CloudEventsPublishOptions, MedallionClient,
};
use serde_json::{Map, json};

let client = MedallionClient::new(ClientConfig::new(
    std::env::var("MEDALLION_BASE_URL")?,
    AuthCredential::api_key(std::env::var("MEDALLION_API_KEY")?),
    std::env::var("MEDALLION_WORKSPACE_ID")?,
))?;
let publisher = client.cloudevents(CloudEventsOptions::default())?;
publisher.ensure_cloudevents_table(None, CallOptions::default()).await?;

let mut data = Map::new();
data.insert("invoice_id".to_string(), json!("inv_100"));
let event = CloudEvent::new("urn:acme:erp", "com.acme.billing.invoice_paid.v1")
    .with_id("evt_001")
    .with_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    .with_data(data);
publisher.publish(&[event], CloudEventsPublishOptions::default()).await?;
```

## Structured errors and retries

```ts
import { MedallionApiError } from "@jimtech/medallion";

try {
  await medallion.tables.append("app_events", rows);
} catch (error) {
  if (error instanceof MedallionApiError) {
    console.error({
      connectCode: error.connectCode,
      reason: error.errorInfoReason,
      requestId: error.requestId,
    });
  }
  throw error;
}
```

Errors expose the Connect/gRPC code, HTTP status, sanitized message, request
ID, decoded `google.rpc.ErrorInfo`, and unknown detail envelopes. They do not
retain raw response bodies, credentials, or row payloads. Branch on code,
domain, and reason — not human-readable message text.

Automatic retry is disabled by default and capped at five total attempts.
Retries use bounded exponential backoff with jitter, honor `Retry-After`,
preserve the exact serialized bytes, and obey the request deadline and
cancellation signal. Appends are retry-safe because the batch idempotency key
makes an exact replay a no-op, never a double write.

## Cancellation, deadlines, and tracing

```ts
const controller = new AbortController();

await medallion.tables.query("SELECT count() FROM app_events", {
  signal: controller.signal,
  timeoutMs: 5_000,
});
```

`timeoutMs` is sent as `Connect-Timeout-Ms` and covers retries and backoff.
Cancellation propagates through requests, polling, and retry waits.

Tracing is optional and uses the application's OpenTelemetry provider; the
SDK does not install or require a dedicated exporter. Telemetry is limited to
safe transport metadata: credentials, tokens, row payloads, and SQL text are
never attached.

## Development

Use Flox for generation, formatting, testing, and verification:

```bash
flox activate -- make fmt
flox activate -- make lint
flox activate -- make test
flox activate -- make build
flox activate -- make generate
flox activate -- make validate
flox activate -- make git-install-check
flox activate -- make audit
```

See [`docs/CONTRIBUTING.md`](./docs/CONTRIBUTING.md) and [`AGENTS.md`](./AGENTS.md)
for contributor and release guidelines. The vendored contracts permit normal
offline checks. The ingest contract tracks the released upstream contract, with
three documented deviations recorded in [`proto/README.md`](./proto/README.md).
