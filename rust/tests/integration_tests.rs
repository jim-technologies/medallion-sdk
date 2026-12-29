use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use medallion_sdk::{
    AppendRowsRequest, ArrowRecordBatch, AuthCredential, CallOptions, ClientConfig, ColumnSchema,
    CreateTableRequest, ERROR_INFO_DOMAIN, GetQueryResultsRequest, GetTableRequest,
    KnownErrorReason, ListTablesRequest, MedallionClient, RetryConfig, Row, RunQueryRequest, Table,
    TableSchema, UpdateTableRequest,
};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const WORKSPACE_ID: &str = "ws_01jz9q5g6rsf7r5ar4rah1b2c3";
const QUERY_NAME: &str = "queries/01jz9q5g6rsf7r5ar4rah1b2c3";

#[derive(Debug, Clone)]
struct CapturedRequest {
    path: String,
    headers: BTreeMap<String, String>,
    body: String,
}

#[derive(Debug, Clone)]
struct MockReply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

async fn spawn_mock_server(replies: Vec<MockReply>) -> (String, Arc<Mutex<Vec<CapturedRequest>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_bg = Arc::clone(&captured);
    let queue = Arc::new(Mutex::new(std::collections::VecDeque::from(replies)));

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let reply = {
                let mut q = queue.lock().unwrap();
                match q.pop_front() {
                    Some(r) => r,
                    None => break,
                }
            };
            let mut buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let header_end;
            loop {
                let n = socket.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = pos + 4;
                    let header_str = String::from_utf8_lossy(&buf[..pos]);
                    let mut lines = header_str.lines();
                    let first = lines.next().unwrap_or("");
                    let path = first.split_whitespace().nth(1).unwrap_or("").to_string();
                    let mut headers = BTreeMap::new();
                    let mut content_len: usize = 0;
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            let kl = k.trim().to_ascii_lowercase();
                            let vl = v.trim().to_string();
                            if kl == "content-length" {
                                content_len = vl.parse().unwrap_or(0);
                            }
                            headers.insert(kl, vl);
                        }
                    }
                    while buf.len() < header_end + content_len {
                        let m = socket.read(&mut tmp).await.unwrap();
                        if m == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..m]);
                    }
                    let body = String::from_utf8_lossy(
                        &buf[header_end..(header_end + content_len).min(buf.len())],
                    )
                    .into_owned();
                    captured_bg.lock().unwrap().push(CapturedRequest {
                        path,
                        headers,
                        body,
                    });
                    break;
                }
            }

            let mut resp = format!(
                "HTTP/1.1 {} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                reply.status,
                reply.body.len()
            );
            for (k, v) in &reply.headers {
                resp.push_str(&format!("{k}: {v}\r\n"));
            }
            resp.push_str("\r\n");
            resp.push_str(&reply.body);
            let _ = socket.write_all(resp.as_bytes()).await;
            let _ = socket.shutdown().await;
        }
    });

    (format!("http://{addr}"), captured)
}

fn encode_varint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push(((n as u8) & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn encode_string_field(field_num: u64, value: &str, out: &mut Vec<u8>) {
    encode_varint((field_num << 3) | 2, out);
    encode_varint(value.len() as u64, out);
    out.extend_from_slice(value.as_bytes());
}

fn encode_error_info(reason: &str, domain: &str, metadata: &[(&str, &str)]) -> String {
    let mut raw = Vec::new();
    encode_string_field(1, reason, &mut raw);
    encode_string_field(2, domain, &mut raw);
    for (k, v) in metadata {
        let mut entry = Vec::new();
        encode_string_field(1, k, &mut entry);
        encode_string_field(2, v, &mut entry);
        encode_varint((3 << 3) | 2, &mut raw);
        encode_varint(entry.len() as u64, &mut raw);
        raw.extend_from_slice(&entry);
    }
    STANDARD_NO_PAD.encode(raw)
}

#[test]
fn config_validation_enforces_origin_and_workspace_boundaries() {
    assert!(
        MedallionClient::new(ClientConfig::new(
            "http://api.example.com",
            AuthCredential::api_key("secret-key"),
            WORKSPACE_ID,
        ))
        .is_err()
    );
    assert!(
        MedallionClient::new(ClientConfig::new(
            "https://api.example.com/v1",
            AuthCredential::api_key("secret-key"),
            WORKSPACE_ID,
        ))
        .is_err()
    );
    assert!(
        MedallionClient::new(ClientConfig::new(
            "https://api.example.com",
            AuthCredential::api_key("secret-key"),
            "invalid_ws",
        ))
        .is_err()
    );
    assert!(
        MedallionClient::new(ClientConfig::new(
            "http://127.0.0.1:8080",
            AuthCredential::access_token("jwt-token"),
            WORKSPACE_ID,
        ))
        .is_ok()
    );
}

#[test]
fn error_policy_matches_proto_error_reasons_registry() {
    let registry_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../proto/error-reasons.json");
    let raw = std::fs::read_to_string(registry_path).unwrap();
    let doc: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(doc["domain"].as_str(), Some(ERROR_INFO_DOMAIN));
    let reasons = doc["reasons"].as_array().unwrap();
    assert_eq!(reasons.len(), 7);
    for entry in reasons {
        let name = entry["reason"].as_str().unwrap();
        let known = KnownErrorReason::parse(name).expect("reason must be registered");
        assert_eq!(known.as_str(), name);
        let policy = known.policy();
        assert_eq!(
            policy.consumer_category,
            entry["consumer_category"].as_str().unwrap()
        );
        assert_eq!(policy.grpc_code, entry["grpc_code"].as_str().unwrap());
        assert_eq!(
            policy.retry_classification,
            entry["retry_policy"]["classification"].as_str().unwrap()
        );
        assert_eq!(
            policy.reuse_idempotency_key,
            entry["retry_policy"]["reuse_idempotency_key"]
                .as_bool()
                .unwrap()
        );
    }
}

#[tokio::test]
async fn all_seven_ingest_rpcs_send_canonical_headers_and_payloads() {
    let replies = vec![
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-create".into())],
            body: json!({"table": {"name": "tables/events", "timeColumn": "at"}}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-get".into())],
            body: json!({"table": {"name": "tables/events", "timeColumn": "at"}}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-list".into())],
            body: json!({"tables": [{"name": "tables/events"}], "nextPageToken": ""}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-update".into())],
            body: json!({"table": {"name": "tables/events"}}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-append".into())],
            body: json!({"acceptedRows": "2", "rowErrors": []}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-query".into())],
            body: json!({
                "name": QUERY_NAME,
                "state": "RUNNING",
                "totalRows": "0"
            })
            .to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-results".into())],
            body: json!({
                "name": QUERY_NAME,
                "state": "SUCCEEDED",
                "rows": [{"level": "info"}],
                "totalRows": "1"
            })
            .to_string(),
        },
    ];
    let (base_url, captured) = spawn_mock_server(replies).await;
    let client = MedallionClient::new(ClientConfig::new(
        base_url,
        AuthCredential::api_key("test-api-key-value"),
        WORKSPACE_ID,
    ))
    .unwrap();

    let created = client
        .ingest()
        .create_table(
            CreateTableRequest {
                table_id: "events".into(),
                table: Table {
                    schema: Some(TableSchema {
                        columns: vec![ColumnSchema::new("at", "TIMESTAMP", false)],
                    }),
                    time_column: "at".into(),
                    ..Default::default()
                },
                request_id: String::new(),
            },
            CallOptions::default()
                .with_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        )
        .await
        .unwrap();
    assert_eq!(created.request_id, "req-create");
    assert_eq!(created.data.table.unwrap().name, "tables/events");

    let fetched = client
        .ingest()
        .get_table(
            GetTableRequest {
                name: "tables/events".into(),
            },
            CallOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(fetched.request_id, "req-get");

    let listed = client
        .ingest()
        .list_tables(
            ListTablesRequest {
                page_size: 10,
                page_token: String::new(),
            },
            CallOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(listed.data.tables.len(), 1);

    client
        .ingest()
        .update_table(
            UpdateTableRequest {
                table: Table {
                    name: "tables/events".into(),
                    schema: Some(TableSchema {
                        columns: vec![
                            ColumnSchema::new("at", "TIMESTAMP", false),
                            ColumnSchema::new("note", "STRING", true),
                        ],
                    }),
                    ..Default::default()
                },
                request_id: String::new(),
            },
            CallOptions::default(),
        )
        .await
        .unwrap();

    let mut row_json = Map::new();
    row_json.insert("at".into(), json!("2026-08-29T01:00:00Z"));
    let appended = client
        .ingest()
        .append_rows(
            AppendRowsRequest {
                table: "tables/events".into(),
                rows: vec![Row {
                    insert_id: "r1".into(),
                    json: row_json,
                }],
                ..Default::default()
            },
            CallOptions::default().with_idempotency_key("batch-001"),
        )
        .await
        .unwrap();
    assert_eq!(appended.data.accepted_rows, 2);

    let run = client
        .ingest()
        .run_query(
            RunQueryRequest {
                query: "SELECT level FROM events".into(),
                timeout_ms: 5000,
                ..Default::default()
            },
            CallOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(run.data.state, "RUNNING");

    let results = client
        .ingest()
        .get_query_results(
            GetQueryResultsRequest {
                name: QUERY_NAME.into(),
                ..Default::default()
            },
            CallOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(results.data.state, "SUCCEEDED");
    assert_eq!(results.data.total_rows, 1);

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 7);
    assert_eq!(
        reqs[0].path,
        "/medallion.ingest.v1.MedallionIngestService/CreateTable"
    );
    assert_eq!(
        reqs[0]
            .headers
            .get("connect-protocol-version")
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        reqs[0]
            .headers
            .get("medallion-workspace-id")
            .map(String::as_str),
        Some(WORKSPACE_ID)
    );
    assert_eq!(
        reqs[0].headers.get("medallion-api-key").map(String::as_str),
        Some("test-api-key-value")
    );
    assert!(!reqs[0].headers.contains_key("x-medallion-workspace-id"));
    assert!(!reqs[0].headers.contains_key("x-medallion-api-key"));
    assert_eq!(
        reqs[0].headers.get("traceparent").map(String::as_str),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(
        reqs[4].headers.get("idempotency-key").map(String::as_str),
        Some("batch-001")
    );
    assert!(reqs[4].body.contains("\"requestId\":\"batch-001\""));
}

#[tokio::test]
async fn decodes_error_info_redacts_secrets_and_retries_bounded_backpressure() {
    let secret = "credential-that-must-not-escape";
    let encoded_backpressure =
        encode_error_info("BACKPRESSURE", ERROR_INFO_DOMAIN, &[("echo", secret)]);
    let replies = vec![
        MockReply {
            status: 429,
            headers: vec![
                ("x-request-id".into(), format!("req-{secret}")),
                ("retry-after".into(), "0".into()),
            ],
            body: json!({
                "code": "resource_exhausted",
                "message": "slow down",
                "details": [{
                    "type": "google.rpc.ErrorInfo",
                    "value": encoded_backpressure
                }]
            })
            .to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-ok".into())],
            body: json!({"tables": []}).to_string(),
        },
    ];
    let (base_url, captured) = spawn_mock_server(replies).await;
    let client = MedallionClient::new(
        ClientConfig::new(base_url, AuthCredential::api_key(secret), WORKSPACE_ID).with_retry(
            RetryConfig {
                max_attempts: 2,
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(50),
                jitter_ratio: 0.0,
            },
        ),
    )
    .unwrap();

    let resp = client
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap();
    assert_eq!(resp.request_id, "req-ok");
    assert_eq!(captured.lock().unwrap().len(), 2);

    // Terminal error (IDEMPOTENCY_MISMATCH) must NOT retry and must scrub credential.
    let encoded_conflict = encode_error_info(
        "IDEMPOTENCY_MISMATCH",
        ERROR_INFO_DOMAIN,
        &[("leaked", secret)],
    );
    let (base_url2, captured2) = spawn_mock_server(vec![MockReply {
        status: 409,
        headers: vec![("x-request-id".into(), format!("req-{secret}"))],
        body: json!({
            "code": "already_exists",
            "details": [{
                "type": "google.rpc.ErrorInfo",
                "value": encoded_conflict
            }]
        })
        .to_string(),
    }])
    .await;
    let client2 = MedallionClient::new(
        ClientConfig::new(base_url2, AuthCredential::api_key(secret), WORKSPACE_ID).with_retry(
            RetryConfig {
                max_attempts: 3,
                initial_backoff: Duration::from_millis(10),
                max_backoff: Duration::from_millis(50),
                jitter_ratio: 0.0,
            },
        ),
    )
    .unwrap();
    let err = client2
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap_err();
    let api = err.as_api_error().expect("expected API error");
    assert_eq!(
        api.known_reason(),
        Some(KnownErrorReason::IdempotencyMismatch)
    );
    assert!(!api.is_retryable(true));
    assert!(!api.request_id.contains(secret));
    assert!(api.request_id.contains("[REDACTED]"));
    assert_eq!(
        api.error_info
            .as_ref()
            .unwrap()
            .metadata
            .get("leaked")
            .map(String::as_str),
        Some("[REDACTED]")
    );
    assert_eq!(captured2.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn rejects_redirects_and_ambiguous_append_payloads() {
    let (base_url, captured) = spawn_mock_server(vec![MockReply {
        status: 302,
        headers: vec![("location".into(), "https://evil.invalid/steal".into())],
        body: String::new(),
    }])
    .await;
    let client = MedallionClient::new(ClientConfig::new(
        base_url,
        AuthCredential::access_token("bearer-tok"),
        WORKSPACE_ID,
    ))
    .unwrap();

    let err = client
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.as_api_error().unwrap().status, 302);
    assert_eq!(captured.lock().unwrap().len(), 1);

    let ambig = client
        .ingest()
        .append_rows(
            AppendRowsRequest {
                table: "tables/events".into(),
                rows: vec![Row::default()],
                arrow_rows: Some(ArrowRecordBatch {
                    serialized_record_batch: vec![1, 2, 3],
                }),
                ..Default::default()
            },
            CallOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(ambig.code(), "MEDALLION_AMBIGUOUS_ROW_PAYLOAD");
}

#[tokio::test]
async fn connect_wire_parity_bearer_timeout_and_terminal_error_info() {
    let encoded_conflict = encode_error_info("WORKSPACE_SELECTOR_CONFLICT", ERROR_INFO_DOMAIN, &[]);
    let encoded_backpressure =
        encode_error_info("BACKPRESSURE", ERROR_INFO_DOMAIN, &[("scope", "table")]);
    let replies = vec![
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-create-bearer".into())],
            body: json!({"table": {"name": "tables/events", "timeColumn": "at"}}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-get-bearer".into())],
            body: json!({"table": {"name": "tables/events", "timeColumn": "at"}}).to_string(),
        },
        MockReply {
            status: 503,
            headers: vec![("x-request-id".into(), "req-bp".into())],
            body: json!({
                "code": "resource_exhausted",
                "message": "slow down",
                "details": [{
                    "type": "google.rpc.ErrorInfo",
                    "value": encoded_backpressure
                }]
            })
            .to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("x-request-id".into(), "req-append-ok".into())],
            body: json!({"acceptedRows": "1", "rowErrors": []}).to_string(),
        },
        MockReply {
            status: 503,
            headers: vec![("x-request-id".into(), "req-selector".into())],
            body: json!({
                "code": "invalid_argument",
                "message": "workspace selector conflict",
                "details": [{
                    "type": "google.rpc.ErrorInfo",
                    "value": encoded_conflict
                }]
            })
            .to_string(),
        },
    ];
    let (base_url, captured) = spawn_mock_server(replies).await;
    let client = MedallionClient::new(
        ClientConfig::new(
            base_url,
            AuthCredential::access_token("bearer-jwt-value"),
            WORKSPACE_ID,
        )
        .with_retry(RetryConfig {
            max_attempts: 3,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(5),
            jitter_ratio: 0.0,
        }),
    )
    .unwrap();

    client
        .ingest()
        .create_table(
            CreateTableRequest {
                table_id: "events".into(),
                table: Table {
                    schema: Some(TableSchema {
                        columns: vec![ColumnSchema::new("at", "TIMESTAMP", false)],
                    }),
                    time_column: "at".into(),
                    ..Default::default()
                },
                request_id: String::new(),
            },
            CallOptions::default().with_idempotency_key("create-key-1"),
        )
        .await
        .unwrap();

    client
        .ingest()
        .get_table(
            GetTableRequest {
                name: "tables/events".into(),
            },
            CallOptions::default(),
        )
        .await
        .unwrap();

    let mut row_json = Map::new();
    row_json.insert("at".into(), json!("2026-08-29T01:00:00Z"));
    let appended = client
        .ingest()
        .append_rows(
            AppendRowsRequest {
                table: "tables/events".into(),
                rows: vec![Row {
                    insert_id: "r1".into(),
                    json: row_json,
                }],
                ..Default::default()
            },
            CallOptions::default().with_idempotency_key("append-key-1"),
        )
        .await
        .unwrap();
    assert_eq!(appended.data.accepted_rows, 1);

    let conflict = client
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap_err();
    let api_conflict = conflict.as_api_error().expect("expected API error");
    assert_eq!(
        api_conflict.known_reason(),
        Some(KnownErrorReason::WorkspaceSelectorConflict)
    );
    assert!(!api_conflict.is_retryable(true));

    let invalid_key = client
        .ingest()
        .append_rows(
            AppendRowsRequest {
                table: "tables/events".into(),
                rows: vec![Row::default()],
                ..Default::default()
            },
            CallOptions::default().with_idempotency_key("bad key"),
        )
        .await
        .unwrap_err();
    assert_eq!(invalid_key.code(), "MEDALLION_INVALID_IDEMPOTENCY_KEY");

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 5);
    // Write RPC carries Authorization: Bearer, no API key, Connect-Timeout-Ms, and Idempotency-Key.
    assert_eq!(
        reqs[0].headers.get("authorization").map(String::as_str),
        Some("Bearer bearer-jwt-value")
    );
    assert!(!reqs[0].headers.contains_key("medallion-api-key"));
    assert!(!reqs[0].headers.contains_key("x-medallion-api-key"));
    assert_eq!(
        reqs[0]
            .headers
            .get("medallion-workspace-id")
            .map(String::as_str),
        Some(WORKSPACE_ID)
    );
    assert_eq!(
        reqs[0].headers.get("idempotency-key").map(String::as_str),
        Some("create-key-1")
    );
    let timeout_ms: u64 = reqs[0]
        .headers
        .get("connect-timeout-ms")
        .expect("connect-timeout-ms")
        .parse()
        .unwrap();
    assert!((1..=30_000).contains(&timeout_ms));
    // Read RPC omits Idempotency-Key.
    assert!(!reqs[1].headers.contains_key("idempotency-key"));
    // Backpressure retry preserves exact body and Idempotency-Key.
    assert_eq!(reqs[2].body, reqs[3].body);
    assert_eq!(
        reqs[2].headers.get("idempotency-key").map(String::as_str),
        Some("append-key-1")
    );
    assert_eq!(
        reqs[3].headers.get("idempotency-key").map(String::as_str),
        Some("append-key-1")
    );
}

#[tokio::test]
async fn response_request_id_prefers_first_nonblank_canonical_header() {
    let replies = vec![
        MockReply {
            status: 200,
            headers: vec![
                ("request-id".into(), "req-canonical".into()),
                ("x-request-id".into(), "req-legacy".into()),
            ],
            body: json!({"tables": []}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![
                ("request-id".into(), "   ".into()),
                ("x-request-id".into(), "req-fallback".into()),
                ("x-correlation-id".into(), "req-corr".into()),
            ],
            body: json!({"tables": []}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![
                ("request-id".into(), "".into()),
                ("x-request-id".into(), "  ".into()),
                ("x-correlation-id".into(), "req-corr".into()),
            ],
            body: json!({"tables": []}).to_string(),
        },
    ];
    let (base_url, _captured) = spawn_mock_server(replies).await;
    let client = MedallionClient::new(ClientConfig::new(
        base_url,
        AuthCredential::api_key("test-api-key"),
        WORKSPACE_ID,
    ))
    .unwrap();

    let r1 = client
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap();
    assert_eq!(r1.request_id, "req-canonical");

    let r2 = client
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap();
    assert_eq!(r2.request_id, "req-fallback");

    let r3 = client
        .ingest()
        .list_tables(ListTablesRequest::default(), CallOptions::default())
        .await
        .unwrap();
    assert_eq!(r3.request_id, "req-corr");
}
