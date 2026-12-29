//! Server-side Rust SDK for `medallion.ingest.v1.MedallionIngestService` and
//! CNCF CloudEvents v1.0 publishing.

mod client;
mod cloudevents;
pub mod error_policy_generated;
mod errors;
mod ingest;
mod request;
mod types;
mod validation;

pub use client::MedallionClient;
pub use cloudevents::{
    CLOUDEVENTS_SPEC_VERSION, CloudEvent, CloudEventExtensionValue, CloudEventsOptions,
    CloudEventsPublishOptions, CloudEventsPublishResult, CloudEventsPublisher,
    DEFAULT_CLOUDEVENT_DATACONTENTTYPE, DEFAULT_CLOUDEVENTS_TABLE, MAX_CLOUDEVENT_DATA_BYTES,
    MAX_CLOUDEVENT_DATA_DEPTH, MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES,
    MAX_CLOUDEVENT_DATASCHEMA_BYTES, MAX_CLOUDEVENT_ID_BYTES, MAX_CLOUDEVENT_SOURCE_BYTES,
    MAX_CLOUDEVENT_SUBJECT_BYTES, MAX_CLOUDEVENT_TYPE_BYTES, MAX_CLOUDEVENTS_BATCH_ROWS,
    SecretHygieneMode, assert_no_scope_spoofing_attribute, cloudevents_table_columns,
    parse_cloudevent_json, stable_idempotency_key, to_cloudevent_json, validate_cloudevent,
};
pub use error_policy_generated::{ERROR_INFO_DOMAIN, ErrorReasonPolicy, KnownErrorReason};
pub use errors::{ApiError, ConnectErrorDetail, ConnectErrorInfo, SdkError};
pub use ingest::IngestClient;
pub use types::{
    AppendRowsRequest, AppendRowsResponse, ArrowRecordBatch, AuthCredential, CallOptions,
    ClientConfig, ColumnSchema, CreateTableRequest, CreateTableResponse, GetQueryResultsRequest,
    GetQueryResultsResponse, GetTableRequest, GetTableResponse, ListTablesRequest,
    ListTablesResponse, ResponseEnvelope, RetryConfig, Row, RowError, RpcStatus, RunQueryRequest,
    RunQueryResponse, Table, TableSchema, UpdateTableRequest, UpdateTableResponse,
};
