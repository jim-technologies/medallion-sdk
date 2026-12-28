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

`medallion-sdk` implements the seven canonical `medallion.ingest.v1.MedallionIngestService`
RPCs over ConnectRPC v1 JSON:

- `create_table`
- `get_table`
- `list_tables`
- `update_table`
- `append_rows`
- `run_query`
- `get_query_results`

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

See [`examples/tables.rs`](./examples/tables.rs) for the complete flow including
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
