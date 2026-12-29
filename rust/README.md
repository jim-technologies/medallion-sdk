# Medallion Rust SDK

Install the Rust SDK directly from Git using the repository-wide release tag
(`vX.Y.Z`, shared across TypeScript, Go, Python, and Rust):

```toml
[dependencies]
medallion-sdk = { git = "https://github.com/jim-technologies/medallion-sdk.git", tag = "v0.3.1" }
```

Pin a full commit SHA (`rev = "..."`) when a deployment requires commit-level
immutability. This crate sets `publish = false` and is distributed from Git
only, not crates.io.

## Surface

`medallion-sdk` matches the TypeScript, Python, and Go SDKs across both
surfaces (see the [repository README](../README.md)):

- The seven canonical `medallion.ingest.v1.MedallionIngestService` RPCs over
  ConnectRPC v1 JSON (`client.ingest()`):
  - `create_table`
  - `get_table`
  - `list_tables`
  - `update_table`
  - `append_rows`
  - `run_query`
  - `get_query_results`
- CNCF CloudEvents v1.0 publishing (`CloudEventsPublisher` / `client.cloudevents(...)`,
  `CloudEvent`, `validate_cloudevent`, `to_cloudevent_json`, `parse_cloudevent_json`,
  `stable_idempotency_key`, `cloudevents_table_columns`) with fail-closed scope
  isolation, client-side secret hygiene (`SecretHygieneMode::Reject` by default,
  optional `SecretHygieneMode::Redact`), W3C Trace Context (`traceparent`)
  validation/forwarding, and deterministic UUIDv5 batch idempotency keys.

## Quickstart

```rust,no_run
use medallion_sdk::{
    AuthCredential, CallOptions, ClientConfig, ColumnSchema, CreateTableRequest, MedallionClient,
    Table, TableSchema,
};

# async fn demo() -> Result<(), Box<dyn std::error::Error>> {
let client = MedallionClient::new(ClientConfig::new(
    std::env::var("MEDALLION_BASE_URL")?,
    AuthCredential::api_key(std::env::var("MEDALLION_API_KEY")?),
    std::env::var("MEDALLION_WORKSPACE_ID")?,
))?;

let created = client
    .ingest()
    .create_table(
        CreateTableRequest {
            table_id: "app_events".to_string(),
            table: Table {
                schema: Some(TableSchema {
                    columns: vec![
                        ColumnSchema::new("occurred_at", "TIMESTAMP", false),
                        ColumnSchema::new("level", "STRING", false),
                    ],
                }),
                time_column: "occurred_at".to_string(),
                ..Default::default()
            },
            request_id: String::new(),
        },
        CallOptions::default(),
    )
    .await?;

println!("table {:?} (request_id={})", created.data.table, created.request_id);
# Ok(())
# }
```

## CNCF CloudEvents v1.0 Publishing

```rust,no_run
use medallion_sdk::{
    AuthCredential, CallOptions, ClientConfig, CloudEvent, CloudEventsOptions,
    CloudEventsPublishOptions, MedallionClient,
};
use serde_json::{Map, Value, json};

# async fn publish_events() -> Result<(), Box<dyn std::error::Error>> {
let client = MedallionClient::new(ClientConfig::new(
    std::env::var("MEDALLION_BASE_URL")?,
    AuthCredential::api_key(std::env::var("MEDALLION_API_KEY")?),
    std::env::var("MEDALLION_WORKSPACE_ID")?,
))?;

let publisher = client.cloudevents(CloudEventsOptions::default())?;
publisher
    .ensure_cloudevents_table(None, CallOptions::default())
    .await?;

let mut data = Map::new();
data.insert("invoice_id".to_string(), json!("inv_100"));
data.insert("amount_cents".to_string(), Value::from(4200));

let event = CloudEvent::new("urn:acme:erp", "com.acme.billing.invoice_paid.v1")
    .with_id("evt_001")
    .with_subject("invoices/inv_100")
    .with_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    .with_data(data);

let result = publisher
    .publish(&[event], CloudEventsPublishOptions::default())
    .await?;

println!(
    "accepted={} table={} key={}",
    result.accepted_rows, result.table_id, result.idempotency_key
);
# Ok(())
# }
```

See [`examples/tables.rs`](./examples/tables.rs) for the complete tables flow including
additive schema evolution, idempotent batch appends, and query polling/pagination.

## Security & Transport Invariants

- **Server-side only**: never embed API keys or access tokens in browser or
  mobile apps.
- **Origin validation**: requires `https://` origin with no credentials, path,
  query, or fragment (`http://` is permitted only for explicit loopback
  development: `localhost`, `127.0.0.0/8`, or `[::1]`).
- **No credential-bearing redirects**: HTTP 3xx responses are returned as API
  errors rather than followed.
- **Credential redaction**: configured API keys and bearer tokens are scrubbed
  from API error messages, `google.rpc.ErrorInfo` metadata, and detail envelopes.
- **Bounded retries**: disabled by default (`max_attempts = 1`), capped at 5
  attempts, exponential backoff with `Retry-After` support, and only executed
  on retry-safe calls.
