use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::errors::{
    ApiError, SdkError, parse_connect_error_details, redact_connect_details, redact_error_info,
    redact_text, sanitize_connect_code, sanitize_text,
};
use crate::types::{AuthCredential, CallOptions, ClientConfig, ResponseEnvelope, RetryConfig};
use crate::validation::{
    normalize_retry_config, validate_base_url, validate_header_value, validate_idempotency_key,
    validate_workspace_id,
};

const MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

pub(crate) const CANONICAL_INGEST_PATHS: &[&str] = &[
    "/medallion.ingest.v1.MedallionIngestService/CreateTable",
    "/medallion.ingest.v1.MedallionIngestService/GetTable",
    "/medallion.ingest.v1.MedallionIngestService/ListTables",
    "/medallion.ingest.v1.MedallionIngestService/UpdateTable",
    "/medallion.ingest.v1.MedallionIngestService/AppendRows",
    "/medallion.ingest.v1.MedallionIngestService/RunQuery",
    "/medallion.ingest.v1.MedallionIngestService/GetQueryResults",
];

#[derive(Debug, Clone)]
pub(crate) struct RequestClient {
    base_url: String,
    auth: AuthCredential,
    workspace_id: String,
    timeout: Duration,
    retry: RetryConfig,
    http: reqwest::Client,
}

impl RequestClient {
    pub(crate) fn new(cfg: ClientConfig) -> Result<Self, SdkError> {
        let base_url = validate_base_url(&cfg.base_url)?;
        let auth = match cfg.auth {
            AuthCredential::ApiKey(v) => {
                let trimmed = v.trim().to_string();
                validate_header_value(&trimmed, "credential")?;
                AuthCredential::ApiKey(trimmed)
            }
            AuthCredential::AccessToken(v) => {
                let trimmed = v.trim().to_string();
                validate_header_value(&trimmed, "credential")?;
                AuthCredential::AccessToken(trimmed)
            }
        };
        validate_workspace_id(&cfg.workspace_id)?;
        let timeout = if cfg.timeout.is_zero() {
            Duration::from_secs(30)
        } else {
            cfg.timeout
        };
        let retry = normalize_retry_config(cfg.retry)?;
        let http = reqwest::Client::builder()
            .redirect(Policy::none())
            .build()
            .map_err(|err| {
                SdkError::client(
                    "MEDALLION_INVALID_OPTIONS",
                    format!("failed to construct HTTP client: {err}"),
                )
            })?;
        Ok(Self {
            base_url,
            auth,
            workspace_id: cfg.workspace_id,
            timeout,
            retry,
            http,
        })
    }

    pub(crate) async fn post_json<Req, Resp>(
        &self,
        canonical_path: &'static str,
        request_body: &Req,
        retry_safe: bool,
        options: &CallOptions,
    ) -> Result<ResponseEnvelope<Resp>, SdkError>
    where
        Req: Serialize,
        Resp: DeserializeOwned,
    {
        if !CANONICAL_INGEST_PATHS.contains(&canonical_path) {
            return Err(SdkError::client(
                "MEDALLION_INVALID_OPTIONS",
                "non-canonical RPC path rejected",
            ));
        }
        let body_bytes = serde_json::to_vec(request_body).map_err(|_| {
            SdkError::client(
                "MEDALLION_INVALID_JSON_BODY",
                "request body must be protobuf JSON serializable",
            )
        })?;
        let url = format!("{}{}", self.base_url, canonical_path);
        let deadline = Instant::now() + self.timeout;
        let redactions = [self.auth.secret_value()];

        for attempt in 1..=self.retry.max_attempts {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(SdkError::client(
                    "MEDALLION_TIMEOUT",
                    "Medallion request timed out",
                ));
            }
            let headers = self.build_headers(remaining, options)?;
            let send_result = self
                .http
                .post(&url)
                .headers(headers)
                .timeout(remaining)
                .body(body_bytes.clone())
                .send()
                .await;

            let response = match send_result {
                Ok(resp) => resp,
                Err(err) => {
                    let classified = classify_transport_error(&err);
                    if retry_safe
                        && attempt < self.retry.max_attempts
                        && !err.is_timeout()
                        && let Some(delay) = self.next_retry_delay(attempt, None, deadline)
                    {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    return Err(classified);
                }
            };

            let status = response.status().as_u16();
            let request_id = first_non_blank_header(
                response.headers(),
                &["request-id", "x-request-id", "x-correlation-id"],
            )
            .map(|v| sanitize_text(&redact_text(v, &redactions), 256))
            .unwrap_or_default();
            let retry_after = response
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);

            if response
                .content_length()
                .is_some_and(|len| len > MAX_RESPONSE_BYTES as u64)
            {
                return Err(SdkError::client_with_request_id(
                    "MEDALLION_RESPONSE_TOO_LARGE",
                    request_id,
                    format!(
                        "Medallion response exceeded the {MAX_RESPONSE_BYTES}-byte safety limit"
                    ),
                ));
            }

            let raw_body = match read_bounded_body(response, MAX_RESPONSE_BYTES).await {
                Ok(bytes) => bytes,
                Err(BodyReadError::TooLarge) => {
                    return Err(SdkError::client_with_request_id(
                        "MEDALLION_RESPONSE_TOO_LARGE",
                        request_id,
                        format!(
                            "Medallion response exceeded the {MAX_RESPONSE_BYTES}-byte safety limit"
                        ),
                    ));
                }
                Err(BodyReadError::Transport(err)) => {
                    if retry_safe
                        && attempt < self.retry.max_attempts
                        && retryable_read_status(status)
                        && let Some(delay) =
                            self.next_retry_delay(attempt, retry_after.as_deref(), deadline)
                    {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                    let code = if err.is_timeout() {
                        "MEDALLION_TIMEOUT"
                    } else {
                        "MEDALLION_NETWORK_ERROR"
                    };
                    let msg = if err.is_timeout() {
                        "Medallion request timed out"
                    } else {
                        "Medallion response body could not be read"
                    };
                    return Err(SdkError::client_with_request_id(code, request_id, msg));
                }
            };

            if !(200..300).contains(&status) {
                let parsed_map = serde_json::from_slice::<Value>(&raw_body)
                    .ok()
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default();
                let (raw_details, raw_info) = parse_connect_error_details(&parsed_map);
                let details = redact_connect_details(raw_details, &redactions);
                let error_info = redact_error_info(raw_info, &redactions);
                let connect_code = parsed_map
                    .get("code")
                    .and_then(Value::as_str)
                    .map(sanitize_connect_code)
                    .map(|c| redact_text(&c, &redactions))
                    .unwrap_or_default();
                let message = if request_id.is_empty() {
                    format!("Medallion API request failed with HTTP {status}.")
                } else {
                    format!(
                        "Medallion API request failed with HTTP {status}. Request ID: {request_id}."
                    )
                };
                let api_err = ApiError {
                    status,
                    code: connect_code,
                    request_id,
                    details,
                    error_info,
                    message,
                };
                if api_err.is_retryable(retry_safe)
                    && attempt < self.retry.max_attempts
                    && let Some(delay) =
                        self.next_retry_delay(attempt, retry_after.as_deref(), deadline)
                {
                    tokio::time::sleep(delay).await;
                    continue;
                }
                return Err(SdkError::from(api_err));
            }

            if raw_body.is_empty() {
                return Err(SdkError::client_with_request_id(
                    "MEDALLION_INVALID_JSON_RESPONSE",
                    request_id,
                    "Medallion response body was empty",
                ));
            }
            let decoded: Resp = serde_json::from_slice(&raw_body).map_err(|_| {
                SdkError::client_with_request_id(
                    "MEDALLION_INVALID_JSON_RESPONSE",
                    request_id.clone(),
                    "Medallion response was not valid protobuf JSON",
                )
            })?;
            return Ok(ResponseEnvelope {
                data: decoded,
                request_id,
            });
        }

        Err(SdkError::client(
            "MEDALLION_NETWORK_ERROR",
            "Medallion request exhausted its retry budget",
        ))
    }

    fn build_headers(
        &self,
        remaining: Duration,
        options: &CallOptions,
    ) -> Result<HeaderMap, SdkError> {
        let mut headers = HeaderMap::new();
        if let Some(tp) = &options.traceparent {
            validate_header_value(tp, "traceparent")?;
            headers.insert(
                HeaderName::from_static("traceparent"),
                HeaderValue::from_str(tp).map_err(|_| {
                    SdkError::client("MEDALLION_INVALID_OPTIONS", "invalid traceparent header")
                })?,
            );
        }
        if let Some(ts) = &options.tracestate {
            validate_header_value(ts, "tracestate")?;
            headers.insert(
                HeaderName::from_static("tracestate"),
                HeaderValue::from_str(ts).map_err(|_| {
                    SdkError::client("MEDALLION_INVALID_OPTIONS", "invalid tracestate header")
                })?,
            );
        }

        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            HeaderName::from_static("connect-protocol-version"),
            HeaderValue::from_static("1"),
        );
        headers.insert(
            HeaderName::from_static("medallion-workspace-id"),
            HeaderValue::from_str(&self.workspace_id).map_err(|_| {
                SdkError::client("MEDALLION_INVALID_WORKSPACE_ID", "invalid workspace ID")
            })?,
        );
        match &self.auth {
            AuthCredential::ApiKey(key) => {
                headers.insert(
                    HeaderName::from_static("medallion-api-key"),
                    HeaderValue::from_str(key).map_err(|_| {
                        SdkError::client("MEDALLION_INVALID_OPTIONS", "invalid API key header")
                    })?,
                );
            }
            AuthCredential::AccessToken(token) => {
                headers.insert(
                    AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| {
                        SdkError::client("MEDALLION_INVALID_OPTIONS", "invalid bearer token header")
                    })?,
                );
            }
        }
        let timeout_ms = if remaining.is_zero() {
            0
        } else {
            remaining.as_nanos().div_ceil(1_000_000).max(1)
        };
        if timeout_ms > 0
            && timeout_ms <= 9_999_999_999
            && let Ok(val) = HeaderValue::from_str(&timeout_ms.to_string())
        {
            headers.insert(HeaderName::from_static("connect-timeout-ms"), val);
        }
        if let Some(key) = &options.idempotency_key {
            validate_idempotency_key(key)?;
            headers.insert(
                HeaderName::from_static("idempotency-key"),
                HeaderValue::from_str(key).map_err(|_| {
                    SdkError::client(
                        "MEDALLION_INVALID_IDEMPOTENCY_KEY",
                        "invalid Idempotency-Key header",
                    )
                })?,
            );
        }
        Ok(headers)
    }

    fn next_retry_delay(
        &self,
        attempt: u32,
        retry_after: Option<&str>,
        deadline: Instant,
    ) -> Option<Duration> {
        let delay = retry_after
            .and_then(parse_retry_after)
            .unwrap_or_else(|| self.exponential_backoff(attempt));
        let remaining = deadline.saturating_duration_since(Instant::now());
        if delay < remaining { Some(delay) } else { None }
    }

    fn exponential_backoff(&self, attempt: u32) -> Duration {
        let mut delay = self.retry.initial_backoff;
        for _ in 1..attempt {
            delay = delay.saturating_mul(2).min(self.retry.max_backoff);
        }
        delay
    }
}

fn first_non_blank_header<'a>(headers: &'a HeaderMap, names: &[&str]) -> Option<&'a str> {
    for name in names {
        for value in headers.get_all(*name) {
            if let Ok(raw) = value.to_str() {
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed);
                }
            }
        }
    }
    None
}

enum BodyReadError {
    TooLarge,
    Transport(reqwest::Error),
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyReadError> {
    let mut out = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(BodyReadError::Transport)? {
        if out.len().saturating_add(chunk.len()) > limit {
            return Err(BodyReadError::TooLarge);
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

fn retryable_read_status(status: u16) -> bool {
    (200..300).contains(&status) || matches!(status, 408 | 429 | 502 | 503 | 504)
}

fn classify_transport_error(err: &reqwest::Error) -> SdkError {
    if err.is_timeout() {
        SdkError::client("MEDALLION_TIMEOUT", "Medallion request timed out")
    } else {
        SdkError::client("MEDALLION_NETWORK_ERROR", "Medallion request failed")
    }
}

fn parse_retry_after(value: &str) -> Option<Duration> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    // Parse IMF-fixdate (RFC 9110 §5.6.7): "Sun, 06 Nov 1994 08:49:37 GMT"
    let target_unix = parse_imf_fixdate(trimmed)?;
    let now_unix = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_secs();
    Some(Duration::from_secs(target_unix.saturating_sub(now_unix)))
}

fn parse_imf_fixdate(s: &str) -> Option<u64> {
    let parts: Vec<&str> = s.split_whitespace().collect();
    if parts.len() != 6 || parts[5] != "GMT" {
        return None;
    }
    let day: i64 = parts[1].parse().ok()?;
    let month: i64 = match parts[2] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[3].parse().ok()?;
    let hms: Vec<&str> = parts[4].split(':').collect();
    if hms.len() != 3 {
        return None;
    }
    let hour: i64 = hms[0].parse().ok()?;
    let min: i64 = hms[1].parse().ok()?;
    let sec: i64 = hms[2].parse().ok()?;
    if !(1..=31).contains(&day)
        || !(0..=23).contains(&hour)
        || !(0..=59).contains(&min)
        || !(0..=60).contains(&sec)
    {
        return None;
    }
    // Howard Hinnant's civil-from-days inverse (UTC).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m_adj = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * m_adj + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs = days.checked_mul(86_400)? + hour * 3600 + min * 60 + sec;
    u64::try_from(secs).ok()
}
