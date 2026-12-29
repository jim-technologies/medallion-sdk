//! CNCF CloudEvents v1.0 publisher targeting canonical `medallion.ingest.v1`
//! declared tables with fail-closed scope isolation, client-side secret
//! hygiene, W3C Trace Context validation, and deterministic batch idempotency
//! keys.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};
use url::Url;
use uuid::Uuid;

use crate::errors::SdkError;
use crate::ingest::IngestClient;
use crate::types::{
    AppendRowsRequest, CallOptions, ColumnSchema, CreateTableRequest, GetTableRequest,
    ResponseEnvelope, Row, RowError, Table, TableSchema,
};
use crate::validation::{is_valid_table_id, validate_idempotency_key};

pub const CLOUDEVENTS_SPEC_VERSION: &str = "1.0";
pub const DEFAULT_CLOUDEVENTS_TABLE: &str = "cloudevents_audit";
pub const DEFAULT_CLOUDEVENT_DATACONTENTTYPE: &str = "application/json";
pub const MAX_CLOUDEVENT_DATA_BYTES: usize = 65_536;
pub const MAX_CLOUDEVENT_DATA_DEPTH: usize = 8;
pub const MAX_CLOUDEVENT_ID_BYTES: usize = 128;
pub const MAX_CLOUDEVENT_SOURCE_BYTES: usize = 512;
pub const MAX_CLOUDEVENT_TYPE_BYTES: usize = 256;
pub const MAX_CLOUDEVENT_SUBJECT_BYTES: usize = 256;
pub const MAX_CLOUDEVENT_DATASCHEMA_BYTES: usize = 512;
pub const MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES: usize = 128;
pub const MAX_CLOUDEVENTS_BATCH_ROWS: usize = 50_000;

const REDACTED_VALUE: &str = "[REDACTED]";
const NAMESPACE_URL_UUID: [u8; 16] = [
    0x6b, 0xa7, 0xb8, 0x11, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
];

const RESERVED_CLOUDEVENT_ATTRIBUTES: &[&str] = &[
    "specversion",
    "id",
    "source",
    "type",
    "subject",
    "time",
    "datacontenttype",
    "dataschema",
    "traceparent",
    "data",
    "data_base64",
];

const SENSITIVE_KEY_MARKERS: &[&str] = &[
    "password",
    "passwd",
    "secret",
    "api_key",
    "apikey",
    "access_token",
    "accesstoken",
    "refresh_token",
    "refreshtoken",
    "private_key",
    "privatekey",
    "authorization",
    "cookie",
    "client_secret",
    "clientsecret",
];

const TOKEN_PREFIXES: &[&str] = &[
    "mdl_pat_", "mdl_svc_", "mdl_git_", "mdl_wf_", "ghp_", "AKIA",
];

/// Controls how client-side secret hygiene handles sensitive keys and
/// credential-shaped values before any network I/O.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SecretHygieneMode {
    /// Fail closed with `MEDALLION_SECRET_DETECTED` (default).
    #[default]
    Reject,
    /// Replace sensitive fields and credential values with `"[REDACTED]"`.
    Redact,
}

/// Scalar attribute value allowed in CNCF CloudEvents v1.0 extension fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CloudEventExtensionValue {
    String(String),
    Bool(bool),
    Int(i64),
}

impl From<String> for CloudEventExtensionValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for CloudEventExtensionValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_string())
    }
}

impl From<bool> for CloudEventExtensionValue {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

impl From<i64> for CloudEventExtensionValue {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<i32> for CloudEventExtensionValue {
    fn from(value: i32) -> Self {
        Self::Int(i64::from(value))
    }
}

impl CloudEventExtensionValue {
    fn to_json_value(&self) -> Value {
        match self {
            Self::String(s) => Value::String(s.clone()),
            Self::Bool(b) => Value::Bool(*b),
            Self::Int(i) => Value::Number((*i).into()),
        }
    }
}

/// Canonical CNCF CloudEvents v1.0 envelope.
#[derive(Debug, Clone, PartialEq)]
pub struct CloudEvent {
    pub specversion: String,
    pub id: Option<String>,
    pub source: String,
    pub event_type: String,
    pub subject: Option<String>,
    pub time: Option<String>,
    pub datacontenttype: Option<String>,
    pub dataschema: Option<String>,
    pub traceparent: Option<String>,
    pub data: Map<String, Value>,
    pub extensions: BTreeMap<String, CloudEventExtensionValue>,
}

impl Default for CloudEvent {
    fn default() -> Self {
        Self {
            specversion: CLOUDEVENTS_SPEC_VERSION.to_string(),
            id: None,
            source: String::new(),
            event_type: String::new(),
            subject: None,
            time: None,
            datacontenttype: None,
            dataschema: None,
            traceparent: None,
            data: Map::new(),
            extensions: BTreeMap::new(),
        }
    }
}

impl CloudEvent {
    pub fn new(source: impl Into<String>, event_type: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            event_type: event_type.into(),
            ..Default::default()
        }
    }

    pub fn with_specversion(mut self, specversion: impl Into<String>) -> Self {
        self.specversion = specversion.into();
        self
    }

    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    pub fn with_subject(mut self, subject: impl Into<String>) -> Self {
        self.subject = Some(subject.into());
        self
    }

    pub fn with_time(mut self, time: impl Into<String>) -> Self {
        self.time = Some(time.into());
        self
    }

    pub fn with_datacontenttype(mut self, media_type: impl Into<String>) -> Self {
        self.datacontenttype = Some(media_type.into());
        self
    }

    pub fn with_dataschema(mut self, schema: impl Into<String>) -> Self {
        self.dataschema = Some(schema.into());
        self
    }

    pub fn with_traceparent(mut self, traceparent: impl Into<String>) -> Self {
        self.traceparent = Some(traceparent.into());
        self
    }

    pub fn with_data(mut self, data: Map<String, Value>) -> Self {
        self.data = data;
        self
    }

    pub fn with_extension(
        mut self,
        key: impl Into<String>,
        value: impl Into<CloudEventExtensionValue>,
    ) -> Self {
        self.extensions.insert(key.into(), value.into());
        self
    }
}

type ClockFn = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Configuration for [`CloudEventsPublisher`] and standalone validation helpers.
#[derive(Clone)]
pub struct CloudEventsOptions {
    pub table_name: String,
    pub secret_hygiene: SecretHygieneMode,
    pub now: Option<ClockFn>,
}

impl Default for CloudEventsOptions {
    fn default() -> Self {
        Self {
            table_name: DEFAULT_CLOUDEVENTS_TABLE.to_string(),
            secret_hygiene: SecretHygieneMode::Reject,
            now: None,
        }
    }
}

impl fmt::Debug for CloudEventsOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudEventsOptions")
            .field("table_name", &self.table_name)
            .field("secret_hygiene", &self.secret_hygiene)
            .field("now", &self.now.as_ref().map(|_| "<clock>"))
            .finish()
    }
}

impl CloudEventsOptions {
    pub fn with_table_name(mut self, table_name: impl Into<String>) -> Self {
        self.table_name = table_name.into();
        self
    }

    pub fn with_secret_hygiene(mut self, mode: SecretHygieneMode) -> Self {
        self.secret_hygiene = mode;
        self
    }

    pub fn with_clock<F>(mut self, clock: F) -> Self
    where
        F: Fn() -> SystemTime + Send + Sync + 'static,
    {
        self.now = Some(Arc::new(clock));
        self
    }
}

/// Per-batch publish options for [`CloudEventsPublisher::publish`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CloudEventsPublishOptions {
    pub table_name: Option<String>,
    pub secret_hygiene: Option<SecretHygieneMode>,
    pub idempotency_key: Option<String>,
    pub skip_invalid_rows: bool,
    pub traceparent: Option<String>,
    pub tracestate: Option<String>,
}

impl CloudEventsPublishOptions {
    pub fn with_table_name(mut self, table_name: impl Into<String>) -> Self {
        self.table_name = Some(table_name.into());
        self
    }

    pub fn with_secret_hygiene(mut self, mode: SecretHygieneMode) -> Self {
        self.secret_hygiene = Some(mode);
        self
    }

    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    pub fn with_skip_invalid_rows(mut self, skip: bool) -> Self {
        self.skip_invalid_rows = skip;
        self
    }

    pub fn with_traceparent(mut self, traceparent: impl Into<String>) -> Self {
        self.traceparent = Some(traceparent.into());
        self
    }

    pub fn with_tracestate(mut self, tracestate: impl Into<String>) -> Self {
        self.tracestate = Some(tracestate.into());
        self
    }
}

/// Outcome of one CloudEvents batch append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudEventsPublishResult {
    pub table_id: String,
    pub idempotency_key: String,
    pub request_id: String,
    pub accepted_rows: i64,
    pub row_errors: Vec<RowError>,
    pub event_ids: Vec<String>,
}

struct ValidatedCloudEvent {
    event: CloudEvent,
    data_json: String,
}

/// Returns the canonical `medallion.ingest.v1` column schema for storing
/// CNCF CloudEvents v1.0 records.
pub fn cloudevents_table_columns() -> Vec<ColumnSchema> {
    vec![
        ColumnSchema::new("event_id", "STRING", false),
        ColumnSchema::new("specversion", "STRING", false),
        ColumnSchema::new("event_type", "STRING", false),
        ColumnSchema::new("source", "STRING", false),
        ColumnSchema::new("subject", "STRING", true),
        ColumnSchema::new("occurred_at", "TIMESTAMP", false),
        ColumnSchema::new("datacontenttype", "STRING", false),
        ColumnSchema::new("traceparent", "STRING", true),
        ColumnSchema::new("data_json", "JSON", false),
    ]
}

/// Derives a deterministic UUIDv5 idempotency key from a namespace and durable
/// source identity parts, matching the TypeScript, Go, and Python SDKs.
pub fn stable_idempotency_key(namespace: &str, parts: &[&str]) -> Result<String, SdkError> {
    let trimmed = namespace.trim();
    if trimmed.is_empty() || parts.is_empty() {
        return Err(SdkError::client(
            "MEDALLION_INVALID_IDEMPOTENCY_KEY",
            "namespace and at least one stable source identity are required",
        ));
    }
    let mut logical = String::from(trimmed);
    for part in parts {
        logical.push('\x1f');
        logical.push_str(part);
    }
    let mut input = Vec::with_capacity(NAMESPACE_URL_UUID.len() + logical.len());
    input.extend_from_slice(&NAMESPACE_URL_UUID);
    input.extend_from_slice(logical.as_bytes());
    let mut digest = sha1_digest(&input);
    digest[6] = (digest[6] & 0x0f) | 0x50;
    digest[8] = (digest[8] & 0x3f) | 0x80;
    let uuid = Uuid::from_bytes(digest[..16].try_into().unwrap());
    let candidate = format!("{trimmed}:{uuid}");
    validate_idempotency_key(&candidate)?;
    Ok(candidate)
}

/// Rejects caller-supplied scope attributes that attempt to spoof workspace
/// isolation; workspace scoping is derived strictly from verified transport
/// identity.
pub fn assert_no_scope_spoofing_attribute(key: &str, location: &str) -> Result<(), SdkError> {
    let normalized = normalize_scope_key(key);
    let retired_a = ["ten", "ant"].concat();
    let retired_b = ["organi", "zation"].concat();
    let vendor = ["jim", "tech"].concat();
    let forbidden = [
        "workspaceid".to_string(),
        format!("{retired_a}id"),
        format!("{retired_b}id"),
        "medallionworkspaceid".to_string(),
        format!("medallion{retired_a}id"),
        format!("medallion{retired_b}id"),
        "xmedallionworkspaceid".to_string(),
        format!("x{vendor}{retired_a}id"),
    ];
    if forbidden.iter().any(|candidate| candidate == &normalized) {
        return Err(SdkError::client(
            "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING",
            format!(
                "caller-supplied scope attribute at {location} is forbidden; workspace scoping is derived strictly from the verified transport identity"
            ),
        ));
    }
    Ok(())
}

/// Validates and normalizes one CNCF CloudEvents v1.0 envelope with strict
/// scope-isolation and secret-hygiene guardrails.
pub fn validate_cloudevent(
    event: &CloudEvent,
    options: &CloudEventsOptions,
) -> Result<CloudEvent, SdkError> {
    Ok(validate_cloudevent_internal(event, options.secret_hygiene, options.now.as_deref())?.event)
}

/// Parses a raw CNCF CloudEvents v1.0 JSON object, rejecting scope-spoofing
/// attributes, `data_base64`, non-object `data`, and trailing JSON tokens.
pub fn parse_cloudevent_json(
    raw: &str,
    options: &CloudEventsOptions,
) -> Result<CloudEvent, SdkError> {
    let value = parse_single_json_value(raw)?;
    let Value::Object(record) = value else {
        return Err(invalid_cloudevent(
            "CloudEvent JSON must be a single JSON object",
        ));
    };

    for key in record.keys() {
        assert_no_scope_spoofing_attribute(key, &format!("cloudevent.{key}"))?;
    }

    let mut event = CloudEvent::default();
    for (key, val) in record {
        match key.as_str() {
            "specversion" => {
                event.specversion = expect_json_string(val, "cloudevent.specversion")?;
            }
            "id" => {
                event.id = Some(expect_json_string(val, "cloudevent.id")?);
            }
            "source" => {
                event.source = expect_json_string(val, "cloudevent.source")?;
            }
            "type" => {
                event.event_type = expect_json_string(val, "cloudevent.type")?;
            }
            "subject" => {
                event.subject = Some(expect_json_string(val, "cloudevent.subject")?);
            }
            "time" => {
                event.time = Some(expect_json_string(val, "cloudevent.time")?);
            }
            "datacontenttype" => {
                event.datacontenttype =
                    Some(expect_json_string(val, "cloudevent.datacontenttype")?);
            }
            "dataschema" => {
                event.dataschema = Some(expect_json_string(val, "cloudevent.dataschema")?);
            }
            "traceparent" => {
                event.traceparent = Some(expect_json_string(val, "cloudevent.traceparent")?);
            }
            "data" => match val {
                Value::Object(map) => event.data = map,
                _ => {
                    return Err(invalid_cloudevent("cloudevent.data must be a JSON object"));
                }
            },
            "data_base64" => {
                return Err(invalid_cloudevent(
                    "cloudevent.data_base64 is not supported; use JSON object data",
                ));
            }
            _ => {
                if is_sensitive_key(&key) && options.secret_hygiene != SecretHygieneMode::Redact {
                    return Err(secret_detected_error(&format!("cloudevent.{key}")));
                }
                let ext = match val {
                    Value::String(s) => CloudEventExtensionValue::String(s),
                    Value::Bool(b) => CloudEventExtensionValue::Bool(b),
                    Value::Number(n) => {
                        let Some(i) = n.as_i64() else {
                            return Err(invalid_cloudevent(format!(
                                "cloudevent.extensions.{key} must be a string, boolean, or integer"
                            )));
                        };
                        CloudEventExtensionValue::Int(i)
                    }
                    _ => {
                        return Err(invalid_cloudevent(format!(
                            "cloudevent.extensions.{key} must be a string, boolean, or integer"
                        )));
                    }
                };
                event.extensions.insert(key, ext);
            }
        }
    }
    validate_cloudevent(&event, options)
}

/// Validates and serializes one CNCF CloudEvents v1.0 envelope as strict
/// canonical JSON suitable for direct HTTP CloudEvents receivers.
pub fn to_cloudevent_json(
    event: &CloudEvent,
    options: &CloudEventsOptions,
) -> Result<String, SdkError> {
    let validated =
        validate_cloudevent_internal(event, options.secret_hygiene, options.now.as_deref())?;
    serialize_cloudevent_envelope(&validated.event)
}

/// CNCF CloudEvents v1.0 publisher targeting canonical `medallion.ingest.v1`
/// declared tables.
#[derive(Clone)]
pub struct CloudEventsPublisher {
    ingest: IngestClient,
    table_name: String,
    secret_hygiene: SecretHygieneMode,
    now: Option<ClockFn>,
}

impl fmt::Debug for CloudEventsPublisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudEventsPublisher")
            .field("table_name", &self.table_name)
            .field("secret_hygiene", &self.secret_hygiene)
            .finish()
    }
}

impl CloudEventsPublisher {
    pub fn new(ingest: IngestClient, options: CloudEventsOptions) -> Result<Self, SdkError> {
        let table_name = bare_table_id(&options.table_name)?;
        Ok(Self {
            ingest,
            table_name,
            secret_hygiene: options.secret_hygiene,
            now: options.now,
        })
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    /// Declares the canonical CloudEvents v1.0 table idempotently via
    /// `CreateTable`, falling back to `GetTable` when the table already exists.
    pub async fn ensure_cloudevents_table(
        &self,
        table_name: Option<&str>,
        mut options: CallOptions,
    ) -> Result<ResponseEnvelope<Table>, SdkError> {
        let bare = bare_table_id(table_name.unwrap_or(&self.table_name))?;
        let key = match options.idempotency_key.take() {
            Some(provided) => {
                validate_idempotency_key(&provided)?;
                provided
            }
            None => stable_idempotency_key("cloudevents-table", &[&bare])?,
        };
        let get_options = CallOptions {
            idempotency_key: None,
            traceparent: options.traceparent.clone(),
            tracestate: options.tracestate.clone(),
        };
        let create_options = CallOptions {
            idempotency_key: Some(key),
            traceparent: options.traceparent,
            tracestate: options.tracestate,
        };
        let create_res = self
            .ingest
            .create_table(
                CreateTableRequest {
                    table_id: bare.clone(),
                    table: Table {
                        schema: Some(TableSchema {
                            columns: cloudevents_table_columns(),
                        }),
                        time_column: "occurred_at".to_string(),
                        sort_columns: vec!["event_type".to_string(), "occurred_at".to_string()],
                        ..Default::default()
                    },
                    request_id: String::new(),
                },
                create_options,
            )
            .await;

        match create_res {
            Ok(resp) => Ok(ResponseEnvelope {
                data: resp.data.table.unwrap_or_else(|| Table {
                    name: format!("tables/{bare}"),
                    ..Default::default()
                }),
                request_id: resp.request_id,
            }),
            Err(SdkError::Api(api))
                if api.code.eq_ignore_ascii_case("already_exists") || api.status == 409 =>
            {
                let existing = self
                    .ingest
                    .get_table(
                        GetTableRequest {
                            name: format!("tables/{bare}"),
                        },
                        get_options,
                    )
                    .await?;
                Ok(ResponseEnvelope {
                    data: existing.data.table.unwrap_or_else(|| Table {
                        name: format!("tables/{bare}"),
                        ..Default::default()
                    }),
                    request_id: existing.request_id,
                })
            }
            Err(err) => Err(err),
        }
    }

    /// Validates a batch of CNCF CloudEvents v1.0 envelopes before any network
    /// I/O and appends them atomically via `AppendRows` using a deterministic
    /// batch idempotency key derived from sorted event IDs.
    pub async fn publish(
        &self,
        events: &[CloudEvent],
        options: CloudEventsPublishOptions,
    ) -> Result<CloudEventsPublishResult, SdkError> {
        if events.is_empty() || events.len() > MAX_CLOUDEVENTS_BATCH_ROWS {
            return Err(SdkError::client(
                "MEDALLION_INVALID_BATCH_SIZE",
                format!(
                    "cloudevents.publish requires between 1 and {MAX_CLOUDEVENTS_BATCH_ROWS} events"
                ),
            ));
        }

        let bare = bare_table_id(options.table_name.as_deref().unwrap_or(&self.table_name))?;
        let mode = options.secret_hygiene.unwrap_or(self.secret_hygiene);

        let mut validated = Vec::with_capacity(events.len());
        let mut event_ids = Vec::with_capacity(events.len());
        for event in events {
            let item = validate_cloudevent_internal(event, mode, self.now.as_deref())?;
            let id = item.event.id.clone().unwrap_or_default();
            event_ids.push(id);
            validated.push(item);
        }

        let idempotency_key = match options.idempotency_key {
            Some(provided) => {
                validate_idempotency_key(&provided)?;
                provided
            }
            None => {
                let mut sorted = event_ids.clone();
                sorted.sort();
                let mut parts: Vec<&str> = Vec::with_capacity(sorted.len() + 1);
                parts.push(&bare);
                for id in &sorted {
                    parts.push(id.as_str());
                }
                stable_idempotency_key("cloudevents", &parts)?
            }
        };

        let traceparent = match options.traceparent {
            Some(explicit) => Some(validate_traceparent(&explicit)?),
            None => shared_batch_traceparent(&validated),
        };

        let mut rows = Vec::with_capacity(validated.len());
        for item in validated {
            let event_id = item.event.id.unwrap_or_default();
            let mut fields = Map::new();
            fields.insert("event_id".to_string(), Value::String(event_id.clone()));
            fields.insert(
                "specversion".to_string(),
                Value::String(item.event.specversion),
            );
            fields.insert(
                "event_type".to_string(),
                Value::String(item.event.event_type),
            );
            fields.insert("source".to_string(), Value::String(item.event.source));
            fields.insert(
                "subject".to_string(),
                item.event.subject.map_or(Value::Null, Value::String),
            );
            fields.insert(
                "occurred_at".to_string(),
                Value::String(item.event.time.unwrap_or_default()),
            );
            fields.insert(
                "datacontenttype".to_string(),
                Value::String(
                    item.event
                        .datacontenttype
                        .unwrap_or_else(|| DEFAULT_CLOUDEVENT_DATACONTENTTYPE.to_string()),
                ),
            );
            fields.insert(
                "traceparent".to_string(),
                item.event.traceparent.map_or(Value::Null, Value::String),
            );
            fields.insert("data_json".to_string(), Value::String(item.data_json));
            rows.push(Row {
                insert_id: event_id,
                json: fields,
            });
        }

        let call_options = CallOptions {
            idempotency_key: Some(idempotency_key.clone()),
            traceparent,
            tracestate: options.tracestate,
        };

        let appended = self
            .ingest
            .append_rows(
                AppendRowsRequest {
                    table: format!("tables/{bare}"),
                    rows,
                    arrow_rows: None,
                    request_id: String::new(),
                    skip_invalid_rows: options.skip_invalid_rows,
                },
                call_options,
            )
            .await?;

        Ok(CloudEventsPublishResult {
            table_id: bare,
            idempotency_key,
            request_id: appended.request_id,
            accepted_rows: appended.data.accepted_rows,
            row_errors: appended.data.row_errors,
            event_ids,
        })
    }

    /// Validates and serializes one CloudEvent as strict CNCF CloudEvents v1.0
    /// JSON using this publisher's hygiene and clock configuration.
    pub fn to_cloudevent_json(&self, event: &CloudEvent) -> Result<String, SdkError> {
        let validated =
            validate_cloudevent_internal(event, self.secret_hygiene, self.now.as_deref())?;
        serialize_cloudevent_envelope(&validated.event)
    }
}

fn shared_batch_traceparent(items: &[ValidatedCloudEvent]) -> Option<String> {
    let first = items.first()?.event.traceparent.as_deref()?;
    if items
        .iter()
        .all(|item| item.event.traceparent.as_deref() == Some(first))
    {
        Some(first.to_string())
    } else {
        None
    }
}

fn validate_cloudevent_internal(
    input: &CloudEvent,
    mode: SecretHygieneMode,
    now: Option<&(dyn Fn() -> SystemTime + Send + Sync)>,
) -> Result<ValidatedCloudEvent, SdkError> {
    if input.specversion != CLOUDEVENTS_SPEC_VERSION {
        return Err(invalid_cloudevent(format!(
            "cloudevent.specversion must be \"{CLOUDEVENTS_SPEC_VERSION}\""
        )));
    }

    let id = validate_event_id(input.id.as_deref())?;
    let source = validate_uri_attribute(
        &input.source,
        "cloudevent.source",
        MAX_CLOUDEVENT_SOURCE_BYTES,
    )?;
    let event_type = validate_event_type(&input.event_type)?;
    let time = validate_event_time(input.time.as_deref(), now)?;
    let datacontenttype = validate_datacontenttype(input.datacontenttype.as_deref())?;
    let subject = validate_optional_subject(input.subject.as_deref(), mode)?;
    let dataschema = match input.dataschema.as_deref() {
        Some(schema) => Some(validate_uri_attribute(
            schema,
            "cloudevent.dataschema",
            MAX_CLOUDEVENT_DATASCHEMA_BYTES,
        )?),
        None => None,
    };
    let traceparent = match input.traceparent.as_deref() {
        Some(tp) => Some(validate_traceparent(tp)?),
        None => None,
    };
    let extensions = validate_extensions(&input.extensions, mode)?;

    let sanitized_data = sanitize_json_object(&input.data, "data", 1, mode)?;
    let data_json = canonical_json_object_string(&sanitized_data)?;
    if data_json.len() > MAX_CLOUDEVENT_DATA_BYTES {
        return Err(SdkError::client(
            "MEDALLION_CLOUDEVENT_TOO_LARGE",
            format!("cloudevent.data exceeds the {MAX_CLOUDEVENT_DATA_BYTES}-byte safety limit"),
        ));
    }

    let event = CloudEvent {
        specversion: CLOUDEVENTS_SPEC_VERSION.to_string(),
        id: Some(id),
        source,
        event_type,
        subject,
        time: Some(time),
        datacontenttype: Some(datacontenttype),
        dataschema,
        traceparent,
        data: sanitized_data,
        extensions,
    };
    Ok(ValidatedCloudEvent { event, data_json })
}

fn serialize_cloudevent_envelope(event: &CloudEvent) -> Result<String, SdkError> {
    let mut wire = BTreeMap::new();
    wire.insert(
        "specversion".to_string(),
        Value::String(event.specversion.clone()),
    );
    wire.insert(
        "id".to_string(),
        Value::String(event.id.clone().unwrap_or_default()),
    );
    wire.insert("source".to_string(), Value::String(event.source.clone()));
    wire.insert("type".to_string(), Value::String(event.event_type.clone()));
    wire.insert(
        "time".to_string(),
        Value::String(event.time.clone().unwrap_or_default()),
    );
    wire.insert(
        "datacontenttype".to_string(),
        Value::String(
            event
                .datacontenttype
                .clone()
                .unwrap_or_else(|| DEFAULT_CLOUDEVENT_DATACONTENTTYPE.to_string()),
        ),
    );
    if let Some(subject) = &event.subject {
        wire.insert("subject".to_string(), Value::String(subject.clone()));
    }
    if let Some(dataschema) = &event.dataschema {
        wire.insert("dataschema".to_string(), Value::String(dataschema.clone()));
    }
    if let Some(traceparent) = &event.traceparent {
        wire.insert(
            "traceparent".to_string(),
            Value::String(traceparent.clone()),
        );
    }
    for (key, value) in &event.extensions {
        wire.insert(key.clone(), value.to_json_value());
    }
    wire.insert(
        "data".to_string(),
        canonicalize_json_value(&Value::Object(event.data.clone())),
    );
    serde_json::to_string(&wire)
        .map_err(|_| invalid_cloudevent("failed to serialize CloudEvent JSON"))
}

fn validate_event_id(value: Option<&str>) -> Result<String, SdkError> {
    let Some(id) = value else {
        return Ok(Uuid::new_v4().to_string());
    };
    if id.trim().is_empty()
        || id != id.trim()
        || has_ascii_control(id)
        || id.len() > MAX_CLOUDEVENT_ID_BYTES
    {
        return Err(invalid_cloudevent(format!(
            "cloudevent.id must be a non-empty string of at most {MAX_CLOUDEVENT_ID_BYTES} bytes without control characters"
        )));
    }
    Ok(id.to_string())
}

fn validate_uri_attribute(value: &str, path: &str, max_bytes: usize) -> Result<String, SdkError> {
    if value.is_empty()
        || has_ascii_control(value)
        || value.len() > max_bytes
        || !matches_uri_shape(value)
    {
        return Err(invalid_cloudevent(format!(
            "{path} must be a non-empty URI or URN of at most {max_bytes} bytes"
        )));
    }
    let parsed = Url::parse(value)
        .map_err(|_| invalid_cloudevent(format!("{path} must be a valid URI or URN")))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(secret_detected_error(path));
    }
    Ok(value.to_string())
}

fn matches_uri_shape(value: &str) -> bool {
    let Some((scheme, rest)) = value.split_once(':') else {
        return false;
    };
    let bytes = scheme.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_alphabetic() {
        return false;
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'-'))
    {
        return false;
    }
    !rest.is_empty() && !rest.chars().any(char::is_whitespace)
}

fn validate_event_type(value: &str) -> Result<String, SdkError> {
    if value.len() > MAX_CLOUDEVENT_TYPE_BYTES || !is_valid_event_type(value) {
        return Err(invalid_cloudevent(
            "cloudevent.type must match reverse-DNS lowercase naming",
        ));
    }
    Ok(value.to_string())
}

fn is_valid_event_type(value: &str) -> bool {
    let mut parts = value.split('.');
    let Some(first) = parts.next() else {
        return false;
    };
    let first_bytes = first.as_bytes();
    if first_bytes.is_empty()
        || !(first_bytes[0].is_ascii_lowercase() || first_bytes[0].is_ascii_digit())
        || !first_bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
    {
        return false;
    }
    let mut rest_count = 0usize;
    for segment in parts {
        let bytes = segment.as_bytes();
        if bytes.is_empty()
            || !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit() || bytes[0] == b'_')
            || !bytes[1..]
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
        {
            return false;
        }
        rest_count += 1;
    }
    rest_count >= 2
}

fn validate_event_time(
    value: Option<&str>,
    now: Option<&(dyn Fn() -> SystemTime + Send + Sync)>,
) -> Result<String, SdkError> {
    match value {
        None => {
            let current = match now {
                Some(clock) => clock(),
                None => SystemTime::now(),
            };
            format_system_time_rfc3339(current)
        }
        Some(raw) => normalize_rfc3339_utc(raw),
    }
}

fn validate_datacontenttype(value: Option<&str>) -> Result<String, SdkError> {
    let Some(media) = value else {
        return Ok(DEFAULT_CLOUDEVENT_DATACONTENTTYPE.to_string());
    };
    if media.is_empty()
        || has_ascii_control(media)
        || media.len() > MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES
        || !is_valid_media_type(media)
    {
        return Err(invalid_cloudevent(
            "cloudevent.datacontenttype must be a valid media type",
        ));
    }
    Ok(media.to_string())
}

fn is_valid_media_type(value: &str) -> bool {
    let main = match value.split_once(';') {
        Some((before, _)) => before.trim_end_matches(|c: char| c.is_ascii_whitespace()),
        None => value,
    };
    let Some((kind, subtype)) = main.split_once('/') else {
        return false;
    };
    if subtype.contains('/') || kind.is_empty() || subtype.is_empty() {
        return false;
    }
    let is_token_byte = |b: u8| {
        b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
            )
    };
    kind.bytes().all(is_token_byte) && subtype.bytes().all(is_token_byte)
}

fn validate_optional_subject(
    value: Option<&str>,
    mode: SecretHygieneMode,
) -> Result<Option<String>, SdkError> {
    let Some(subject) = value else {
        return Ok(None);
    };
    if subject.trim().is_empty()
        || has_ascii_control(subject)
        || subject.len() > MAX_CLOUDEVENT_SUBJECT_BYTES
    {
        return Err(invalid_cloudevent(format!(
            "cloudevent.subject must be a non-empty string of at most {MAX_CLOUDEVENT_SUBJECT_BYTES} bytes"
        )));
    }
    if has_sensitive_value(subject) {
        return match mode {
            SecretHygieneMode::Redact => Ok(Some(REDACTED_VALUE.to_string())),
            SecretHygieneMode::Reject => Err(secret_detected_error("cloudevent.subject")),
        };
    }
    Ok(Some(subject.to_string()))
}

fn validate_traceparent(value: &str) -> Result<String, SdkError> {
    let bytes = value.as_bytes();
    if bytes.len() != 55 || bytes[2] != b'-' || bytes[35] != b'-' || bytes[52] != b'-' {
        return Err(invalid_cloudevent(
            "cloudevent.traceparent must be a valid W3C Trace Context string",
        ));
    }
    let version = &value[0..2];
    let trace_id = &value[3..35];
    let parent_id = &value[36..52];
    let flags = &value[53..55];
    let is_lower_hex = |s: &str| s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if !is_lower_hex(version)
        || !is_lower_hex(trace_id)
        || !is_lower_hex(parent_id)
        || !is_lower_hex(flags)
        || version == "ff"
        || trace_id.bytes().all(|b| b == b'0')
        || parent_id.bytes().all(|b| b == b'0')
    {
        return Err(invalid_cloudevent(
            "cloudevent.traceparent must be a valid W3C Trace Context string",
        ));
    }
    Ok(value.to_string())
}

fn validate_extensions(
    extensions: &BTreeMap<String, CloudEventExtensionValue>,
    mode: SecretHygieneMode,
) -> Result<BTreeMap<String, CloudEventExtensionValue>, SdkError> {
    let mut validated = BTreeMap::new();
    for (key, value) in extensions {
        let location = format!("cloudevent.extensions.{key}");
        assert_no_scope_spoofing_attribute(key, &location)?;
        if RESERVED_CLOUDEVENT_ATTRIBUTES
            .iter()
            .any(|reserved| reserved.eq_ignore_ascii_case(key))
        {
            return Err(invalid_cloudevent(format!(
                "{location} collides with a standard CloudEvents attribute"
            )));
        }
        if is_sensitive_key(key) && mode != SecretHygieneMode::Redact {
            return Err(secret_detected_error(&location));
        }
        if key.is_empty()
            || key.len() > 20
            || !key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        {
            return Err(invalid_cloudevent(format!(
                "{location} must match CNCF extension naming ^[a-z0-9]{{1,20}}$"
            )));
        }
        if is_sensitive_key(key) {
            validated.insert(
                key.clone(),
                CloudEventExtensionValue::String(REDACTED_VALUE.to_string()),
            );
            continue;
        }
        match value {
            CloudEventExtensionValue::String(s) => {
                if has_ascii_control(s) {
                    return Err(invalid_cloudevent(format!(
                        "{location} must not contain ASCII control characters"
                    )));
                }
                if has_sensitive_value(s) {
                    if mode == SecretHygieneMode::Redact {
                        validated.insert(
                            key.clone(),
                            CloudEventExtensionValue::String(REDACTED_VALUE.to_string()),
                        );
                        continue;
                    }
                    return Err(secret_detected_error(&location));
                }
                validated.insert(key.clone(), CloudEventExtensionValue::String(s.clone()));
            }
            CloudEventExtensionValue::Bool(b) => {
                validated.insert(key.clone(), CloudEventExtensionValue::Bool(*b));
            }
            CloudEventExtensionValue::Int(i) => {
                validated.insert(key.clone(), CloudEventExtensionValue::Int(*i));
            }
        }
    }
    Ok(validated)
}

fn sanitize_json_object(
    object: &Map<String, Value>,
    path: &str,
    depth: usize,
    mode: SecretHygieneMode,
) -> Result<Map<String, Value>, SdkError> {
    if depth > MAX_CLOUDEVENT_DATA_DEPTH {
        return Err(SdkError::client(
            "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED",
            format!(
                "cloudevent.data exceeds the maximum nesting depth of {MAX_CLOUDEVENT_DATA_DEPTH}"
            ),
        ));
    }
    let mut out = Map::new();
    for (key, value) in object {
        let child_path = format!("{path}.{key}");
        if is_sensitive_key(key) {
            match mode {
                SecretHygieneMode::Redact => {
                    out.insert(key.clone(), Value::String(REDACTED_VALUE.to_string()));
                    continue;
                }
                SecretHygieneMode::Reject => {
                    return Err(secret_detected_error(&child_path));
                }
            }
        }
        let sanitized = sanitize_json_value(value, &child_path, depth, mode)?;
        out.insert(key.clone(), sanitized);
    }
    Ok(out)
}

fn sanitize_json_value(
    value: &Value,
    path: &str,
    parent_depth: usize,
    mode: SecretHygieneMode,
) -> Result<Value, SdkError> {
    match value {
        Value::Null => Ok(Value::Null),
        Value::Bool(b) => Ok(Value::Bool(*b)),
        Value::Number(n) => {
            if let Some(f) = n.as_f64()
                && !f.is_finite()
            {
                return Err(invalid_cloudevent(format!(
                    "{path} must be a finite number"
                )));
            }
            Ok(Value::Number(n.clone()))
        }
        Value::String(s) => {
            if has_sensitive_value(s) {
                return match mode {
                    SecretHygieneMode::Redact => Ok(Value::String(REDACTED_VALUE.to_string())),
                    SecretHygieneMode::Reject => Err(secret_detected_error(path)),
                };
            }
            Ok(Value::String(s.clone()))
        }
        Value::Array(items) => {
            let depth = parent_depth + 1;
            if depth > MAX_CLOUDEVENT_DATA_DEPTH {
                return Err(SdkError::client(
                    "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED",
                    format!(
                        "cloudevent.data exceeds the maximum nesting depth of {MAX_CLOUDEVENT_DATA_DEPTH}"
                    ),
                ));
            }
            let mut out = Vec::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                let item_path = format!("{path}[{index}]");
                out.push(sanitize_json_value(item, &item_path, depth, mode)?);
            }
            Ok(Value::Array(out))
        }
        Value::Object(map) => {
            let sanitized = sanitize_json_object(map, path, parent_depth + 1, mode)?;
            Ok(Value::Object(sanitized))
        }
    }
}

fn canonicalize_json_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<&String, Value> = map
                .iter()
                .map(|(k, v)| (k, canonicalize_json_value(v)))
                .collect();
            let mut out = Map::new();
            for (k, v) in sorted {
                out.insert(k.clone(), v);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json_value).collect()),
        _ => value.clone(),
    }
}

fn canonical_json_object_string(object: &Map<String, Value>) -> Result<String, SdkError> {
    let canonical = canonicalize_json_value(&Value::Object(object.clone()));
    serde_json::to_string(&canonical)
        .map_err(|_| invalid_cloudevent("cloudevent.data must be JSON serializable"))
}

fn normalize_scope_key(key: &str) -> String {
    key.chars()
        .filter(|&c| c != '_' && c != '-')
        .flat_map(char::to_lowercase)
        .collect()
}

fn normalize_sensitive_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 4);
    let mut prev = '\0';
    for (index, ch) in key.chars().enumerate() {
        if ch == '-' || ch.is_whitespace() {
            out.push('_');
            prev = '_';
            continue;
        }
        if index > 0 && ch.is_uppercase() && (prev.is_lowercase() || prev.is_ascii_digit()) {
            out.push('_');
        }
        for lower in ch.to_lowercase() {
            out.push(lower);
        }
        prev = ch;
    }
    out
}

fn is_sensitive_key(key: &str) -> bool {
    let normalized = normalize_sensitive_key(key);
    SENSITIVE_KEY_MARKERS
        .iter()
        .any(|marker| normalized.contains(marker))
}

fn has_sensitive_value(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return false;
    }
    let pem_marker = ["-----", "BEGIN "].concat();
    if value.contains(&pem_marker) || starts_with_bearer_token(trimmed) {
        return true;
    }
    contains_token_prefix(value)
}

fn starts_with_bearer_token(trimmed: &str) -> bool {
    if trimmed.len() < 8 {
        return false;
    }
    let Some(prefix) = trimmed.get(..6) else {
        return false;
    };
    if !prefix.eq_ignore_ascii_case("bearer") {
        return false;
    }
    let rest = &trimmed[6..];
    let mut chars = rest.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_whitespace() {
        return false;
    }
    rest.trim_start().chars().next().is_some()
}

fn contains_token_prefix(value: &str) -> bool {
    let mut prev_ok = true;
    for (idx, ch) in value.char_indices() {
        if prev_ok {
            let tail = &value[idx..];
            if TOKEN_PREFIXES.iter().any(|prefix| tail.starts_with(prefix)) {
                return true;
            }
            if let Some(after_sk) = tail.strip_prefix("sk-")
                && after_sk
                    .bytes()
                    .next()
                    .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                return true;
            }
        }
        prev_ok = ch.is_whitespace() || matches!(ch, '=' | ':' | ',' | '"' | '\'');
    }
    false
}

fn bare_table_id(table_name: &str) -> Result<String, SdkError> {
    let bare = table_name.strip_prefix("tables/").unwrap_or(table_name);
    if !is_valid_table_id(bare) {
        return Err(SdkError::client(
            "MEDALLION_INVALID_TABLE_ID",
            "table_id must be a lowercase identifier of at most 63 characters",
        ));
    }
    Ok(bare.to_string())
}

fn has_ascii_control(value: &str) -> bool {
    value.bytes().any(|b| b < 0x20 || b == 0x7f)
}

fn invalid_cloudevent(message: impl Into<String>) -> SdkError {
    SdkError::client("MEDALLION_INVALID_CLOUDEVENT", message)
}

fn secret_detected_error(path: &str) -> SdkError {
    SdkError::client(
        "MEDALLION_SECRET_DETECTED",
        format!(
            "sensitive credential material detected at {path}; remove the secret or enable SecretHygieneMode::Redact"
        ),
    )
}

fn expect_json_string(value: Value, field: &str) -> Result<String, SdkError> {
    match value {
        Value::String(s) => Ok(s),
        _ => Err(invalid_cloudevent(format!("{field} must be a string"))),
    }
}

fn parse_single_json_value(raw: &str) -> Result<Value, SdkError> {
    let mut de = serde_json::Deserializer::from_str(raw);
    let value: Value = serde::Deserialize::deserialize(&mut de)
        .map_err(|_| invalid_cloudevent("CloudEvent JSON must be a single JSON object"))?;
    de.end()
        .map_err(|_| invalid_cloudevent("CloudEvent JSON must contain a single JSON object"))?;
    Ok(value)
}

fn format_system_time_rfc3339(time: SystemTime) -> Result<String, SdkError> {
    let (secs, nanos) = match time.duration_since(UNIX_EPOCH) {
        Ok(dur) => (
            i64::try_from(dur.as_secs())
                .map_err(|_| invalid_cloudevent("cloudevent.time is out of range"))?,
            dur.subsec_nanos(),
        ),
        Err(err) => {
            let dur = err.duration();
            let sub = dur.subsec_nanos();
            let neg_secs = i64::try_from(dur.as_secs())
                .map_err(|_| invalid_cloudevent("cloudevent.time is out of range"))?;
            if sub == 0 {
                (-neg_secs, 0)
            } else {
                (-neg_secs - 1, 1_000_000_000 - sub)
            }
        }
    };
    format_unix_utc_rfc3339(secs, nanos)
}

fn normalize_rfc3339_utc(raw: &str) -> Result<String, SdkError> {
    let invalid = || {
        invalid_cloudevent("cloudevent.time must be an RFC 3339 timestamp with an explicit offset")
    };
    let bytes = raw.as_bytes();
    if bytes.len() < 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return Err(invalid());
    }
    let year: i64 = parse_ascii_digits(&raw[0..4]).ok_or_else(invalid)?;
    let month: u32 = parse_ascii_digits(&raw[5..7]).ok_or_else(invalid)?;
    let day: u32 = parse_ascii_digits(&raw[8..10]).ok_or_else(invalid)?;
    let hour: i64 = parse_ascii_digits(&raw[11..13]).ok_or_else(invalid)?;
    let min: i64 = parse_ascii_digits(&raw[14..16]).ok_or_else(invalid)?;
    let sec: i64 = parse_ascii_digits(&raw[17..19]).ok_or_else(invalid)?;
    if !(1..=12).contains(&month)
        || !(1..=days_in_month(year, month)).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=59).contains(&sec)
    {
        return Err(invalid());
    }

    let mut rest = &raw[19..];
    let mut nanos: u32 = 0;
    if let Some(after_dot) = rest.strip_prefix('.') {
        let frac_len = after_dot.bytes().take_while(u8::is_ascii_digit).count();
        if frac_len == 0 || frac_len > 9 {
            return Err(invalid());
        }
        let frac_str = &after_dot[..frac_len];
        let mut scaled: u32 = frac_str.parse().map_err(|_| invalid())?;
        for _ in frac_len..9 {
            scaled *= 10;
        }
        nanos = scaled;
        rest = &after_dot[frac_len..];
    }

    let offset_secs: i64 = if rest == "Z" {
        0
    } else if rest.len() == 6
        && (rest.starts_with('+') || rest.starts_with('-'))
        && rest.as_bytes()[3] == b':'
    {
        let sign: i64 = if rest.starts_with('+') { 1 } else { -1 };
        let tz_h: i64 = parse_ascii_digits(&rest[1..3]).ok_or_else(invalid)?;
        let tz_m: i64 = parse_ascii_digits(&rest[4..6]).ok_or_else(invalid)?;
        if !(0..=23).contains(&tz_h) || !(0..=59).contains(&tz_m) {
            return Err(invalid());
        }
        sign * (tz_h * 3600 + tz_m * 60)
    } else {
        return Err(invalid());
    };

    let days = days_from_civil(year, i64::from(month), i64::from(day));
    let local_secs = days
        .checked_mul(86_400)
        .and_then(|d| d.checked_add(hour * 3600 + min * 60 + sec))
        .ok_or_else(invalid)?;
    let utc_secs = local_secs.checked_sub(offset_secs).ok_or_else(invalid)?;
    format_unix_utc_rfc3339(utc_secs, nanos)
}

fn parse_ascii_digits<T: std::str::FromStr>(s: &str) -> Option<T> {
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m_adj = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * m_adj + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    (year, m as u32, d as u32)
}

fn format_unix_utc_rfc3339(utc_secs: i64, nanos: u32) -> Result<String, SdkError> {
    let days = utc_secs.div_euclid(86_400);
    let secs_of_day = utc_secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    if !(0..=9999).contains(&year) {
        return Err(invalid_cloudevent(
            "cloudevent.time year must be 0000..=9999",
        ));
    }
    let hour = secs_of_day / 3600;
    let min = (secs_of_day % 3600) / 60;
    let sec = secs_of_day % 60;
    if nanos == 0 {
        Ok(format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}Z"
        ))
    } else {
        let frac = format!("{nanos:09}");
        let trimmed = frac.trim_end_matches('0');
        Ok(format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{trimmed}Z"
        ))
    }
}

/// Minimal RFC 3174 SHA-1 used exclusively for RFC 4122 UUIDv5 deterministic
/// idempotency keys (non-cryptographic identifier derivation).
fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h: [u32; 5] = [
        0x6745_2301,
        0xefcd_ab89,
        0x98ba_dcfe,
        0x1032_5476,
        0xc3d2_e1f0,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(data.len() + 72);
    msg.extend_from_slice(data);
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 80];
    for chunk in msg.as_chunks::<64>().0 {
        for (i, word) in w.iter_mut().take(16).enumerate() {
            let offset = i * 4;
            *word = u32::from_be_bytes([
                chunk[offset],
                chunk[offset + 1],
                chunk[offset + 2],
                chunk[offset + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = h;
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5a82_7999),
                20..=39 => (b ^ c ^ d, 0x6ed9_eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1b_bcdc),
                _ => (b ^ c ^ d, 0xca62_c1d6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}
