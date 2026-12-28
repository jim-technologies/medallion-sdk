//! Tables quickstart for the Medallion Rust SDK: declare a table, evolve its
//! schema additively, append a batch idempotently, and read it back with one
//! ClickHouse SQL statement. Run from a trusted server; never ship credentials
//! to a browser.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use medallion_sdk::{
    AppendRowsRequest, AuthCredential, CallOptions, ClientConfig, ColumnSchema, CreateTableRequest,
    GetQueryResultsRequest, MedallionClient, Row, RunQueryRequest, Table, TableSchema,
    UpdateTableRequest,
};
use serde_json::{Map, Value, json};

fn required_env(name: &str) -> String {
    let value = std::env::var(name).unwrap_or_default();
    let trimmed = value.trim();
    assert!(!trimmed.is_empty(), "{name} is required");
    trimmed.to_string()
}

fn make_row(occurred_at: &str, run_id: &str, seq: i64, level: &str) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("occurred_at".to_string(), json!(occurred_at));
    map.insert("run_id".to_string(), json!(run_id));
    map.insert("seq".to_string(), json!(seq));
    map.insert("level".to_string(), json!(level));
    map
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = MedallionClient::new(
        ClientConfig::new(
            required_env("MEDALLION_BASE_URL"),
            AuthCredential::api_key(required_env("MEDALLION_API_KEY")),
            required_env("MEDALLION_WORKSPACE_ID"),
        )
        .with_timeout(Duration::from_secs(30)),
    )?;

    let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let run_id = format!("example_{now_ms}");
    let occurred_at = "2026-08-29T01:00:00Z";

    let mut columns = vec![
        ColumnSchema::new("occurred_at", "TIMESTAMP", false),
        ColumnSchema::new("run_id", "STRING", false),
        ColumnSchema::new("seq", "INT64", false),
        ColumnSchema::new("level", "STRING", false),
    ];

    let created = client
        .ingest()
        .create_table(
            CreateTableRequest {
                table_id: "app_events".to_string(),
                table: Table {
                    schema: Some(TableSchema {
                        columns: columns.clone(),
                    }),
                    time_column: "occurred_at".to_string(),
                    ..Default::default()
                },
                request_id: String::new(),
            },
            CallOptions::default(),
        )
        .await?;
    let table_name = created
        .data
        .table
        .as_ref()
        .map(|t| t.name.clone())
        .unwrap_or_else(|| "tables/app_events".to_string());
    println!("table {table_name}");

    columns.push(ColumnSchema::new("trace_id", "STRING", true));
    client
        .ingest()
        .update_table(
            UpdateTableRequest {
                table: Table {
                    name: table_name.clone(),
                    schema: Some(TableSchema { columns }),
                    ..Default::default()
                },
                request_id: String::new(),
            },
            CallOptions::default(),
        )
        .await?;

    let appended = client
        .ingest()
        .append_rows(
            AppendRowsRequest {
                table: table_name,
                rows: vec![
                    Row {
                        insert_id: format!("{run_id}:1"),
                        json: make_row(occurred_at, &run_id, 1, "info"),
                    },
                    Row {
                        insert_id: format!("{run_id}:2"),
                        json: make_row(occurred_at, &run_id, 2, "warn"),
                    },
                ],
                ..Default::default()
            },
            CallOptions::default().with_idempotency_key(format!("quickstart:{run_id}")),
        )
        .await?;
    println!("appended {}", appended.data.accepted_rows);

    let first = client
        .ingest()
        .run_query(
            RunQueryRequest {
                query: format!(
                    "SELECT run_id, seq, level FROM app_events WHERE run_id = '{run_id}' ORDER BY seq"
                ),
                timeout_ms: 10_000,
                ..Default::default()
            },
            CallOptions::default(),
        )
        .await?;

    let query_name = first.data.name;
    let mut state = first.data.state;
    let mut rows = first.data.rows;
    let mut next_page_token = first.data.next_page_token;
    let mut delay = Duration::from_millis(200);
    while state == "RUNNING" {
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(2));
        let polled = client
            .ingest()
            .get_query_results(
                GetQueryResultsRequest {
                    name: query_name.clone(),
                    ..Default::default()
                },
                CallOptions::default(),
            )
            .await?;
        state = polled.data.state;
        rows = polled.data.rows;
        next_page_token = polled.data.next_page_token;
    }
    if state == "FAILED" {
        return Err("query failed".into());
    }
    loop {
        for row in rows {
            println!("row {row:?}");
        }
        if next_page_token.is_empty() {
            break;
        }
        let page = client
            .ingest()
            .get_query_results(
                GetQueryResultsRequest {
                    name: query_name.clone(),
                    page_token: next_page_token,
                    ..Default::default()
                },
                CallOptions::default(),
            )
            .await?;
        rows = page.data.rows;
        next_page_token = page.data.next_page_token;
    }
    Ok(())
}
