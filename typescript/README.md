# Medallion TypeScript SDK

Install the TypeScript SDK directly from Git using the repository-wide release
tag (`vX.Y.Z`, shared across TypeScript, Go, Python, and Rust). Requires
Node.js `>=26`:

```bash
npm install --allow-git=all 'git+https://github.com/jim-technologies/medallion-sdk.git#v0.3.1'
```

Pin a full Git commit SHA when a deployment requires commit-level immutability.
This package sets `"private": true` and is distributed from Git only, not npm.
pnpm 12's defaults refuse this Git install because the root package builds
`typescript/dist/` during `prepare` and pulls its Git-hosted
`invariantprotocol` dependency; install with npm as shown above.

## Surface

`@jimtech/medallion` ships ESM and CommonJS bundles plus TypeScript
declarations from `typescript/dist/` via the root `package.json` entrypoints
(see the [repository README](../README.md)):

- High-level tabular client (`client.tables`): `create`, `get`, `list`,
  `iterate`, `update`, `append` (JSON rows or Arrow IPC `Uint8Array`), and
  `query` (sync-first with transparent poll-and-paginate async iteration).
- Low-level protocol client (`client.ingest`, `ProtocolIngestClient`) for the
  exact seven canonical `medallion.ingest.v1.MedallionIngestService` unary
  RPCs (`createTable`, `getTable`, `listTables`, `updateTable`, `appendRows`,
  `runQuery`, `getQueryResults`).
- CNCF CloudEvents v1.0 publishing (`CloudEventsPublisher`,
  `validateCloudEvent`, `toCloudEventJson`, `CLOUDEVENTS_TABLE_COLUMNS`) with
  fail-closed scope isolation, client-side secret hygiene (`"reject"` default
  or `"redact"`), W3C `traceparent` validation/forwarding, and deterministic
  UUIDv5 batch idempotency keys.
- Compatibility adapters (`BigQueryCompatAdapter`, `TrackCompatAdapter`).

## Quickstart

```ts
import { MedallionClient } from "@jimtech/medallion";

const medallion = new MedallionClient({
  baseUrl: process.env.MEDALLION_BASE_URL!,
  apiKey: process.env.MEDALLION_API_KEY!,
  workspaceId: process.env.MEDALLION_WORKSPACE_ID!,
  timeoutMs: 30_000,
});

await medallion.tables.create({
  tableId: "app_events",
  columns: [
    { name: "occurred_at", type: "TIMESTAMP" },
    { name: "level", type: "STRING" },
    { name: "message", type: "STRING", nullable: true },
  ],
  timeColumn: "occurred_at",
});

const appended = await medallion.tables.append(
  "app_events",
  [
    {
      occurred_at: "2026-08-29T01:00:00Z",
      level: "info",
      message: "service started",
    },
  ],
  { insertIds: ["boot:1"] },
);
console.log(appended.acceptedRows, appended.idempotencyKey);

const result = await medallion.tables.query(
  "SELECT level, count() AS events FROM app_events GROUP BY level",
  { serverTimeoutMs: 10_000 },
);
for await (const row of result) {
  console.log(row.level, row.events);
}
```

See [`examples/tables.ts`](../examples/tables.ts) for the complete tables flow
including additive schema evolution, idempotent replay, `dryRun` planning, and
pagination.

## CNCF CloudEvents v1.0 Publishing

```ts
import { CloudEventsPublisher, MedallionClient } from "@jimtech/medallion";

const medallion = new MedallionClient({
  baseUrl: process.env.MEDALLION_BASE_URL!,
  apiKey: process.env.MEDALLION_API_KEY!,
  workspaceId: process.env.MEDALLION_WORKSPACE_ID!,
});

const publisher = new CloudEventsPublisher(medallion);
await publisher.ensureCloudEventsTable();

const published = await publisher.publish([
  {
    id: "evt_001",
    source: "urn:acme:erp",
    type: "com.acme.billing.invoice_paid.v1",
    subject: "invoices/inv_100",
    traceparent:
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    data: { invoice_id: "inv_100", amount_cents: 4200 },
  },
]);
console.log(published.acceptedRows, published.tableId, published.idempotencyKey);
```

## Errors, Retries, Deadlines, and Tracing

```ts
import { MedallionApiError, isRetryableConnectError } from "@jimtech/medallion";

try {
  await medallion.tables.append("app_events", rows);
} catch (error) {
  if (error instanceof MedallionApiError) {
    console.error({
      connectCode: error.connectCode,
      reason: error.errorInfoReason,
      requestId: error.requestId,
      retryable: isRetryableConnectError(error, { idempotent: true }),
    });
  }
  throw error;
}
```

- Retries are disabled by default (`maxAttempts: 1`) and capped at 5 attempts,
  using bounded jittered exponential backoff and honoring `Retry-After` on
  retry-safe operations only.
- Pass `signal` (`AbortSignal`) and `timeoutMs` (`Connect-Timeout-Ms`) to bound
  requests, query polling, and retry waits.
- Enable `tracing: true` (or a `TracingConfig`) to emit OpenTelemetry spans
  with W3C Trace Context propagation (`traceparent`, `tracestate`); credentials,
  row payloads, and SQL text are never attached.

## Security & Transport Invariants

- **Server-side only**: never embed API keys or bearer access tokens in browser
  or mobile bundles.
- **Immutable workspace binding**: one client binds one canonical
  `workspaceId` (`^ws_[0-9a-hjkmnp-tv-z]{26}$`) and exactly one credential
  (`apiKey` via `Medallion-Api-Key`, or `accessToken` via
  `Authorization: Bearer <token>`). Canonical and legacy `X-Medallion-*`
  headers cannot be overridden by callers or trace propagators.
- **Origin & redirect safety**: requires an `https://` origin with no
  credentials, path, query, or fragment (`http://` is permitted only for
  explicit loopback development). HTTP redirects are refused
  (`redirect: "error"`), and response correlation reads `Request-Id` first with
  `X-Request-Id` fallback.
