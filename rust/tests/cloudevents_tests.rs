use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use medallion_sdk::{
    AuthCredential, CallOptions, ClientConfig, CloudEvent, CloudEventsOptions,
    CloudEventsPublishOptions, CloudEventsPublisher, DEFAULT_CLOUDEVENTS_TABLE,
    MAX_CLOUDEVENT_DATA_BYTES, MedallionClient, SecretHygieneMode, parse_cloudevent_json,
    stable_idempotency_key, to_cloudevent_json, validate_cloudevent,
};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const WORKSPACE_ID: &str = "ws_01jz9q5g6rsf7r5ar4rah1b2c3";
const VALID_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
const CREATE_TABLE_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/CreateTable";
const GET_TABLE_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/GetTable";
const APPEND_ROWS_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/AppendRows";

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
    let queue = Arc::new(Mutex::new(VecDeque::from(replies)));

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
            loop {
                let n = socket.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let header_end = pos + 4;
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

fn new_test_client(base_url: String) -> MedallionClient {
    MedallionClient::new(ClientConfig::new(
        base_url,
        AuthCredential::api_key("scoped-example-key"),
        WORKSPACE_ID,
    ))
    .unwrap()
}

fn json_object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(map) => map,
        _ => panic!("expected JSON object"),
    }
}

#[tokio::test]
async fn ensure_cloudevents_table_creates_canonical_schema_and_falls_back_on_already_exists() {
    let replies = vec![
        MockReply {
            status: 200,
            headers: vec![("request-id".into(), "req_ce_create".into())],
            body: json!({
                "table": {
                    "name": format!("tables/{DEFAULT_CLOUDEVENTS_TABLE}"),
                    "timeColumn": "occurred_at"
                }
            })
            .to_string(),
        },
        MockReply {
            status: 409,
            headers: vec![("x-request-id".into(), "req_ce_conflict".into())],
            body: json!({"code": "already_exists"}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("request-id".into(), "req_ce_get".into())],
            body: json!({"table": {"name": "tables/erp_events"}}).to_string(),
        },
    ];
    let (base_url, captured) = spawn_mock_server(replies).await;
    let client = new_test_client(base_url);
    let publisher = client.cloudevents(CloudEventsOptions::default()).unwrap();

    let created = publisher
        .ensure_cloudevents_table(None, CallOptions::default())
        .await
        .unwrap();
    assert_eq!(created.request_id, "req_ce_create");
    assert_eq!(created.data.name, "tables/cloudevents_audit");

    let existing = publisher
        .ensure_cloudevents_table(Some("erp_events"), CallOptions::default())
        .await
        .unwrap();
    assert_eq!(existing.request_id, "req_ce_get");
    assert_eq!(existing.data.name, "tables/erp_events");

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[0].path, CREATE_TABLE_PATH);
    let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
    assert_eq!(body["tableId"], "cloudevents_audit");
    assert_eq!(body["table"]["timeColumn"], "occurred_at");
    assert_eq!(
        body["table"]["sortColumns"],
        json!(["event_type", "occurred_at"])
    );
    let col_names: Vec<&str> = body["table"]["schema"]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        col_names,
        vec![
            "event_id",
            "specversion",
            "event_type",
            "source",
            "subject",
            "occurred_at",
            "datacontenttype",
            "traceparent",
            "data_json",
        ]
    );
    assert_eq!(reqs[1].path, CREATE_TABLE_PATH);
    assert_eq!(reqs[2].path, GET_TABLE_PATH);
    assert!(!reqs[2].headers.contains_key("idempotency-key"));
}

#[tokio::test]
async fn publish_valid_cloudevents_forwards_idempotency_key_and_w3c_traceparent() {
    let replies = vec![
        MockReply {
            status: 200,
            headers: vec![("request-id".into(), "req_ce_pub_1".into())],
            body: json!({"acceptedRows": "2"}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("request-id".into(), "req_ce_pub_2".into())],
            body: json!({"acceptedRows": "2"}).to_string(),
        },
        MockReply {
            status: 200,
            headers: vec![("request-id".into(), "req_ce_pub_3".into())],
            body: json!({"acceptedRows": "1"}).to_string(),
        },
    ];
    let (base_url, captured) = spawn_mock_server(replies).await;
    let client = new_test_client(base_url);

    // 2026-12-24T12:00:00Z = 1798113600 seconds since UNIX_EPOCH.
    let fixed_time = UNIX_EPOCH + Duration::from_secs(1_798_113_600);
    let publisher = CloudEventsPublisher::new(
        client.ingest().clone(),
        CloudEventsOptions::default().with_clock(move || fixed_time),
    )
    .unwrap();

    let event_a = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
        .with_id("evt_001")
        .with_subject("invoices/inv_100")
        .with_traceparent(VALID_TRACEPARENT)
        .with_data(json_object(json!({
            "invoice_id": "inv_100",
            "amount_cents": 4200,
            "note": "task-123 desk-lamp"
        })));
    let event_b = CloudEvent::new(
        "https://api.acme.com/billing",
        "io.jimtech.medallion.orders.created.v1",
    )
    .with_id("evt_002")
    .with_time("2026-12-24T11:30:00Z")
    .with_data(json_object(json!({"order_id": "ord_200"})));

    let first = publisher
        .publish(
            &[event_a.clone(), event_b.clone()],
            CloudEventsPublishOptions::default()
                .with_traceparent(VALID_TRACEPARENT)
                .with_tracestate("rojo=00f067aa0ba902b7"),
        )
        .await
        .unwrap();
    let retry_reordered = publisher
        .publish(
            &[event_b, event_a.clone()],
            CloudEventsPublishOptions::default(),
        )
        .await
        .unwrap();
    let explicit_key = publisher
        .publish(
            &[event_a],
            CloudEventsPublishOptions::default().with_idempotency_key("caller-batch-key-42"),
        )
        .await
        .unwrap();

    assert_eq!(first.accepted_rows, 2);
    assert_eq!(first.table_id, "cloudevents_audit");
    assert_eq!(first.request_id, "req_ce_pub_1");
    assert_eq!(first.event_ids, vec!["evt_001", "evt_002"]);
    assert_eq!(first.idempotency_key, retry_reordered.idempotency_key);
    assert_eq!(explicit_key.idempotency_key, "caller-batch-key-42");

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[0].path, APPEND_ROWS_PATH);
    assert_eq!(
        reqs[0].headers.get("idempotency-key").map(String::as_str),
        Some(first.idempotency_key.as_str())
    );
    assert_eq!(
        reqs[0].headers.get("traceparent").map(String::as_str),
        Some(VALID_TRACEPARENT)
    );
    assert_eq!(
        reqs[0].headers.get("tracestate").map(String::as_str),
        Some("rojo=00f067aa0ba902b7")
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
        Some("scoped-example-key")
    );

    let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
    assert_eq!(body["table"], "tables/cloudevents_audit");
    assert_eq!(body["requestId"], first.idempotency_key);
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["insertId"], "evt_001");
    assert_eq!(
        rows[0]["json"],
        json!({
            "event_id": "evt_001",
            "specversion": "1.0",
            "event_type": "com.acme.odoo.invoice_paid.v1",
            "source": "urn:acme:erp-odoo",
            "subject": "invoices/inv_100",
            "occurred_at": "2026-12-24T12:00:00Z",
            "datacontenttype": "application/json",
            "traceparent": VALID_TRACEPARENT,
            "data_json": "{\"amount_cents\":4200,\"invoice_id\":\"inv_100\",\"note\":\"task-123 desk-lamp\"}"
        })
    );
    assert_eq!(rows[1]["json"]["subject"], Value::Null);
    assert_eq!(rows[1]["json"]["traceparent"], Value::Null);

    // Single-event publish with event.traceparent propagates traceparent on HTTP header too,
    // and explicit caller idempotency key is forwarded in header and requestId.
    assert_eq!(
        reqs[2].headers.get("idempotency-key").map(String::as_str),
        Some("caller-batch-key-42")
    );
    assert_eq!(
        reqs[2].headers.get("traceparent").map(String::as_str),
        Some(VALID_TRACEPARENT)
    );
    let body2: Value = serde_json::from_str(&reqs[2].body).unwrap();
    assert_eq!(body2["requestId"], "caller-batch-key-42");
}

#[tokio::test]
async fn rejects_invalid_required_attributes_and_invalid_traceparent_before_network_io() {
    let (base_url, captured) = spawn_mock_server(Vec::new()).await;
    let client = new_test_client(base_url);
    let publisher = client.cloudevents(CloudEventsOptions::default()).unwrap();

    // Wrong specversion
    let bad_spec = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
        .with_specversion("0.3");
    let err = publisher
        .publish(&[bad_spec], CloudEventsPublishOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "MEDALLION_INVALID_CLOUDEVENT");

    // Blank id
    let blank_id =
        CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1").with_id("   ");
    let err = publisher
        .publish(&[blank_id], CloudEventsPublishOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "MEDALLION_INVALID_CLOUDEVENT");

    // Blank source
    let blank_source = CloudEvent::new("", "com.acme.odoo.invoice_paid.v1");
    let err = publisher
        .publish(&[blank_source], CloudEventsPublishOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "MEDALLION_INVALID_CLOUDEVENT");

    // Blank and invalid type
    for bad_type in ["", "invoice_paid", "Com.Acme.Invoice.v1", "one.two"] {
        let ev = CloudEvent::new("urn:acme:erp-odoo", bad_type);
        let err = publisher
            .publish(&[ev], CloudEventsPublishOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), "MEDALLION_INVALID_CLOUDEVENT");
    }

    // Invalid traceparent on event (all-zero trace id, all-zero parent id, version ff, wrong length)
    for bad_tp in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "not-a-traceparent",
    ] {
        let ev = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
            .with_traceparent(bad_tp);
        let err = publisher
            .publish(&[ev], CloudEventsPublishOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), "MEDALLION_INVALID_CLOUDEVENT");
    }

    // Invalid time without offset
    let bad_time = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
        .with_time("2026-12-24T12:00:00");
    let err = publisher
        .publish(&[bad_time], CloudEventsPublishOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "MEDALLION_INVALID_CLOUDEVENT");

    // Empty batch
    let err = publisher
        .publish(&[], CloudEventsPublishOptions::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), "MEDALLION_INVALID_BATCH_SIZE");

    assert_eq!(
        captured.lock().unwrap().len(),
        0,
        "no HTTP request may be sent when validation fails"
    );
}

#[tokio::test]
async fn rejects_secret_hygiene_violations_before_network_io_and_supports_redaction() {
    let (base_url, captured) = spawn_mock_server(vec![MockReply {
        status: 200,
        headers: vec![("request-id".into(), "req_redacted".into())],
        body: json!({"acceptedRows": "1"}).to_string(),
    }])
    .await;
    let client = new_test_client(base_url);
    let strict_publisher = client.cloudevents(CloudEventsOptions::default()).unwrap();

    let fake_pat = ["mdl", "_pat_", "example1234567890abcdef"].concat();
    let fake_svc = ["mdl", "_svc_", "example1234567890abcdef"].concat();
    let fake_git = ["mdl", "_git_", "example1234567890abcdef"].concat();
    let fake_sk = ["sk", "-", "example1234567890abcdef"].concat();
    let fake_ghp = ["ghp", "_", "example", &"0".repeat(29)].concat();
    let fake_aws = ["AKIA", "EXAMPLE123456789"].concat();
    let fake_pem = ["-----", "BEGIN ", "PRIVATE ", "KEY-----", "\nplaceholder"].concat();
    let fake_bearer = ["Bearer ", "example-token-placeholder"].concat();

    for sensitive_key in [
        "password",
        "secret",
        "api_key",
        "apiKey",
        "access_token",
        "refresh_token",
        "private_key",
        "authorization",
        "cookie",
        "client_secret",
    ] {
        let ev = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1").with_data(
            json_object(json!({"nested": { sensitive_key: "placeholder-secret" }})),
        );
        let err = strict_publisher
            .publish(&[ev], CloudEventsPublishOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), "MEDALLION_SECRET_DETECTED");
    }

    for token in [
        &fake_pat,
        &fake_svc,
        &fake_git,
        &fake_sk,
        &fake_ghp,
        &fake_aws,
        &fake_pem,
        &fake_bearer,
    ] {
        let ev = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
            .with_data(json_object(json!({"items": [{"header": token}]})));
        let err = strict_publisher
            .publish(&[ev], CloudEventsPublishOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), "MEDALLION_SECRET_DETECTED");
        assert!(
            !err.to_string().contains(token.as_str()),
            "error message must never echo secret material"
        );
    }

    assert_eq!(
        captured.lock().unwrap().len(),
        0,
        "strict secret hygiene must block before any HTTP request is sent"
    );

    let redacting_publisher = client
        .cloudevents(CloudEventsOptions::default().with_secret_hygiene(SecretHygieneMode::Redact))
        .unwrap();
    let redacted_res = redacting_publisher
        .publish(
            &[
                CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
                    .with_id("evt_redacted_1")
                    .with_subject(fake_bearer.clone())
                    .with_data(json_object(json!({
                        "order_id": "ord_1",
                        "api_key": "placeholder-secret",
                        "token": fake_pat,
                        "auth": fake_bearer,
                    }))),
            ],
            CloudEventsPublishOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(redacted_res.accepted_rows, 1);

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    let body: Value = serde_json::from_str(&reqs[0].body).unwrap();
    let row = &body["rows"][0]["json"];
    assert_eq!(row["subject"], "[REDACTED]");
    let data_json = row["data_json"].as_str().unwrap();
    assert!(data_json.contains("\"[REDACTED]\""));
    assert!(!data_json.contains("placeholder-secret"));
    assert!(!data_json.contains("mdl_pat_"));
    assert!(!data_json.contains("example-token-placeholder"));
}

#[tokio::test]
async fn rejects_scope_spoofing_fail_closed_even_in_redact_mode() {
    let (base_url, captured) = spawn_mock_server(Vec::new()).await;
    let client = new_test_client(base_url);
    let publisher = client
        .cloudevents(CloudEventsOptions::default().with_secret_hygiene(SecretHygieneMode::Redact))
        .unwrap();

    let retired_snake = ["ten", "ant", "id"].join("_");
    let retired_camel = ["ten", "ant", "Id"].concat();
    let retired_org = ["organi", "zation", "id"].join("_");

    for key in [
        "workspace_id",
        "workspaceId",
        "medallionworkspaceid",
        retired_snake.as_str(),
        retired_camel.as_str(),
        retired_org.as_str(),
    ] {
        let ev = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
            .with_extension(key, WORKSPACE_ID);
        let err = publisher
            .publish(&[ev], CloudEventsPublishOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING");

        let raw = json!({
            "specversion": "1.0",
            "source": "urn:acme:erp-odoo",
            "type": "com.acme.odoo.invoice_paid.v1",
            key: WORKSPACE_ID
        })
        .to_string();
        let parse_err = parse_cloudevent_json(
            &raw,
            &CloudEventsOptions::default().with_secret_hygiene(SecretHygieneMode::Redact),
        )
        .unwrap_err();
        assert_eq!(parse_err.code(), "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING");
    }

    assert_eq!(captured.lock().unwrap().len(), 0);
}

#[test]
fn validates_json_serialization_parsing_bounds_and_cross_sdk_idempotency_key() {
    // Deterministic UUIDv5 matches TypeScript, Python, and Go byte-for-byte.
    let key_ab =
        stable_idempotency_key("cloudevents", &["cloudevents_audit", "evt_001", "evt_002"])
            .unwrap();
    assert_eq!(key_ab, "cloudevents:72003712-9bfc-5ebb-8bb3-f053aaad8ff2");

    // Strict CloudEvents v1.0 JSON serialization without HTML escaping.
    let ev = CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
        .with_id("evt_json_1")
        .with_subject("invoices/42")
        .with_time("2026-12-24T14:00:00+02:00")
        .with_dataschema("https://schemas.acme.com/invoice-paid/v1.json")
        .with_traceparent(VALID_TRACEPARENT)
        .with_extension("partitionkey", "shard-a")
        .with_extension("retrycount", 2)
        .with_data(json_object(json!({"expr": "a < b & c > d", "paid": true})));
    let raw = to_cloudevent_json(&ev, &CloudEventsOptions::default()).unwrap();
    assert!(raw.contains("\"expr\":\"a < b & c > d\""));
    let parsed: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(parsed["specversion"], "1.0");
    assert_eq!(parsed["time"], "2026-12-24T12:00:00Z");
    assert_eq!(parsed["partitionkey"], "shard-a");
    assert_eq!(parsed["retrycount"], 2);
    assert_eq!(parsed["traceparent"], VALID_TRACEPARENT);

    // Roundtrip parse_cloudevent_json
    let reparsed = parse_cloudevent_json(&raw, &CloudEventsOptions::default()).unwrap();
    assert_eq!(reparsed.id.as_deref(), Some("evt_json_1"));
    assert_eq!(reparsed.time.as_deref(), Some("2026-12-24T12:00:00Z"));

    // Rejects trailing tokens, null data, data_base64, and URI credentials
    assert_eq!(
        parse_cloudevent_json(
            r#"{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1"} {"extra":1}"#,
            &CloudEventsOptions::default()
        )
        .unwrap_err()
        .code(),
        "MEDALLION_INVALID_CLOUDEVENT"
    );
    assert_eq!(
        parse_cloudevent_json(
            r#"{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1","data":null}"#,
            &CloudEventsOptions::default()
        )
        .unwrap_err()
        .code(),
        "MEDALLION_INVALID_CLOUDEVENT"
    );
    assert_eq!(
        parse_cloudevent_json(
            r#"{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1","data_base64":"YWJj"}"#,
            &CloudEventsOptions::default()
        )
        .unwrap_err()
        .code(),
        "MEDALLION_INVALID_CLOUDEVENT"
    );
    let userinfo_source = ["https://user", ":", "placeholder@api.acme.com"].concat();
    assert_eq!(
        validate_cloudevent(
            &CloudEvent::new(userinfo_source, "com.acme.odoo.invoice_paid.v1"),
            &CloudEventsOptions::default()
        )
        .unwrap_err()
        .code(),
        "MEDALLION_SECRET_DETECTED"
    );

    // Depth 8 passes, depth 9 fails with MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED
    let depth8 = json!({"a": {"b": {"c": {"d": {"e": {"f": {"g": {"leaf": 1}}}}}}}});
    assert!(
        validate_cloudevent(
            &CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
                .with_data(json_object(depth8.clone())),
            &CloudEventsOptions::default()
        )
        .is_ok()
    );
    let depth9 = json!({"root": depth8});
    assert_eq!(
        validate_cloudevent(
            &CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
                .with_data(json_object(depth9)),
            &CloudEventsOptions::default()
        )
        .unwrap_err()
        .code(),
        "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED"
    );

    // Oversized data fails with MEDALLION_CLOUDEVENT_TOO_LARGE
    let huge = "x".repeat(MAX_CLOUDEVENT_DATA_BYTES);
    assert_eq!(
        validate_cloudevent(
            &CloudEvent::new("urn:acme:erp-odoo", "com.acme.odoo.invoice_paid.v1")
                .with_data(json_object(json!({"blob": huge}))),
            &CloudEventsOptions::default()
        )
        .unwrap_err()
        .code(),
        "MEDALLION_CLOUDEVENT_TOO_LARGE"
    );
}
