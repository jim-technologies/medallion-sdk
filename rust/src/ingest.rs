use uuid::Uuid;

use crate::errors::SdkError;
use crate::request::RequestClient;
use crate::types::{
    AppendRowsRequest, AppendRowsResponse, CallOptions, CreateTableRequest, CreateTableResponse,
    GetQueryResultsRequest, GetQueryResultsResponse, GetTableRequest, GetTableResponse,
    ListTablesRequest, ListTablesResponse, ResponseEnvelope, RunQueryRequest, RunQueryResponse,
    Table, UpdateTableRequest, UpdateTableResponse,
};
use crate::validation::{
    MAX_QUERY_BYTES, is_valid_query_name, is_valid_table_id, is_valid_table_name,
    validate_idempotency_key,
};

const CREATE_TABLE_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/CreateTable";
const GET_TABLE_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/GetTable";
const LIST_TABLES_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/ListTables";
const UPDATE_TABLE_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/UpdateTable";
const APPEND_ROWS_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/AppendRows";
const RUN_QUERY_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/RunQuery";
const GET_QUERY_RESULTS_PATH: &str = "/medallion.ingest.v1.MedallionIngestService/GetQueryResults";

/// Typed client for the seven canonical `medallion.ingest.v1.MedallionIngestService` RPCs.
#[derive(Debug, Clone)]
pub struct IngestClient {
    requests: RequestClient,
}

impl IngestClient {
    pub(crate) fn new(requests: RequestClient) -> Self {
        Self { requests }
    }

    pub async fn create_table(
        &self,
        mut request: CreateTableRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<CreateTableResponse>, SdkError> {
        if !is_valid_table_id(&request.table_id) {
            return Err(SdkError::client(
                "MEDALLION_INVALID_TABLE_ID",
                "table_id must be a lowercase identifier of at most 63 characters",
            ));
        }
        require_schema(&request.table)?;
        let stamped = resolve_idempotency(options, &mut request.request_id)?;
        self.requests
            .post_json(CREATE_TABLE_PATH, &request, true, &stamped)
            .await
    }

    pub async fn get_table(
        &self,
        request: GetTableRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<GetTableResponse>, SdkError> {
        require_table_name(&request.name)?;
        self.requests
            .post_json(GET_TABLE_PATH, &request, true, &options)
            .await
    }

    pub async fn list_tables(
        &self,
        request: ListTablesRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<ListTablesResponse>, SdkError> {
        self.requests
            .post_json(LIST_TABLES_PATH, &request, true, &options)
            .await
    }

    pub async fn update_table(
        &self,
        mut request: UpdateTableRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<UpdateTableResponse>, SdkError> {
        require_table_name(&request.table.name)?;
        require_schema(&request.table)?;
        let stamped = resolve_idempotency(options, &mut request.request_id)?;
        self.requests
            .post_json(UPDATE_TABLE_PATH, &request, true, &stamped)
            .await
    }

    pub async fn append_rows(
        &self,
        mut request: AppendRowsRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<AppendRowsResponse>, SdkError> {
        require_table_name(&request.table)?;
        let has_json = !request.rows.is_empty();
        let has_arrow = request.arrow_rows.is_some();
        if has_json == has_arrow {
            return Err(SdkError::client(
                "MEDALLION_AMBIGUOUS_ROW_PAYLOAD",
                "an append batch requires exactly one of JSON rows or one Arrow record batch",
            ));
        }
        let stamped = resolve_idempotency(options, &mut request.request_id)?;
        self.requests
            .post_json(APPEND_ROWS_PATH, &request, true, &stamped)
            .await
    }

    pub async fn run_query(
        &self,
        request: RunQueryRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<RunQueryResponse>, SdkError> {
        if request.query.trim().is_empty() {
            return Err(SdkError::client(
                "MEDALLION_INVALID_QUERY",
                "query requires one SQL statement",
            ));
        }
        if request.query.len() > MAX_QUERY_BYTES {
            return Err(SdkError::client(
                "MEDALLION_INVALID_QUERY",
                format!("query must not exceed {MAX_QUERY_BYTES} bytes"),
            ));
        }
        self.requests
            .post_json(RUN_QUERY_PATH, &request, true, &options)
            .await
    }

    pub async fn get_query_results(
        &self,
        request: GetQueryResultsRequest,
        options: CallOptions,
    ) -> Result<ResponseEnvelope<GetQueryResultsResponse>, SdkError> {
        if !is_valid_query_name(&request.name) {
            return Err(SdkError::client(
                "MEDALLION_INVALID_QUERY",
                "query results require the \"queries/{query}\" name returned by RunQuery",
            ));
        }
        self.requests
            .post_json(GET_QUERY_RESULTS_PATH, &request, true, &options)
            .await
    }
}

fn require_table_name(name: &str) -> Result<(), SdkError> {
    if !is_valid_table_name(name) {
        return Err(SdkError::client(
            "MEDALLION_INVALID_TABLE_ID",
            "table must be a resource name of the form \"tables/{table}\"",
        ));
    }
    Ok(())
}

fn require_schema(table: &Table) -> Result<(), SdkError> {
    let has_cols = table
        .schema
        .as_ref()
        .is_some_and(|schema| !schema.columns.is_empty());
    if !has_cols {
        return Err(SdkError::client(
            "MEDALLION_INVALID_SCHEMA",
            "a table declaration requires at least one column",
        ));
    }
    Ok(())
}

fn resolve_idempotency(
    mut options: CallOptions,
    request_id: &mut String,
) -> Result<CallOptions, SdkError> {
    let key = match options.idempotency_key.take() {
        Some(provided) => {
            validate_idempotency_key(&provided)?;
            provided
        }
        None => Uuid::new_v4().to_string(),
    };
    if request_id.is_empty() {
        *request_id = key.clone();
    }
    options.idempotency_key = Some(key);
    Ok(options)
}
