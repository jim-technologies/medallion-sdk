//! Server-side Rust SDK for `medallion.ingest.v1.MedallionIngestService`.

mod client;
pub mod error_policy_generated;
mod errors;
mod ingest;
mod request;
mod types;
mod validation;

pub use client::MedallionClient;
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
