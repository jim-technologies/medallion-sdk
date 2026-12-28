use std::collections::BTreeMap;
use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD, URL_SAFE, URL_SAFE_NO_PAD};
use serde_json::Value;

use crate::error_policy_generated::{ERROR_INFO_DOMAIN, KnownErrorReason};

/// Lossless wire representation of one Connect error detail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectErrorDetail {
    pub detail_type: String,
    pub value: Vec<u8>,
}

/// Stable `google.rpc.ErrorInfo` projection returned by Medallion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectErrorInfo {
    pub reason: String,
    pub domain: String,
    pub metadata: BTreeMap<String, String>,
}

/// Structured API error returned on non-2xx HTTP responses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiError {
    pub status: u16,
    pub code: String,
    pub request_id: String,
    pub details: Vec<ConnectErrorDetail>,
    pub error_info: Option<ConnectErrorInfo>,
    pub message: String,
}

impl ApiError {
    /// Returns the known error reason when `error_info` carries the canonical
    /// `medallion.jimtech.io` domain and a registered reason.
    pub fn known_reason(&self) -> Option<KnownErrorReason> {
        let info = self.error_info.as_ref()?;
        if info.domain != ERROR_INFO_DOMAIN {
            return None;
        }
        KnownErrorReason::parse(&info.reason)
    }

    /// Reports whether the failure is transient only when the caller has
    /// independently established that replaying the exact operation is safe.
    pub fn is_retryable(&self, safely_idempotent: bool) -> bool {
        if !safely_idempotent {
            return false;
        }
        if let Some(info) = &self.error_info {
            if info.domain == ERROR_INFO_DOMAIN {
                if let Some(known) = KnownErrorReason::parse(&info.reason) {
                    let policy = known.policy();
                    if !policy.reuse_idempotency_key
                        || !self.code.eq_ignore_ascii_case(policy.grpc_code)
                    {
                        return false;
                    }
                    return matches!(
                        policy.retry_classification,
                        "bounded_transient_retry"
                            | "bounded_transient_retry_idempotent_operations_only"
                    );
                }
                if !info.reason.is_empty() {
                    return false;
                }
            } else if !info.domain.is_empty() || !info.reason.is_empty() {
                return false;
            }
        }
        let code = self.code.trim().to_ascii_lowercase();
        if !code.is_empty() {
            return matches!(
                code.as_str(),
                "deadline_exceeded" | "resource_exhausted" | "unavailable"
            );
        }
        matches!(self.status, 408 | 429 | 502 | 503 | 504)
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ApiError {}

/// Top-level error returned by the Medallion Rust SDK.
#[derive(Debug, thiserror::Error)]
pub enum SdkError {
    #[error("{message}")]
    Client {
        code: &'static str,
        request_id: String,
        message: String,
    },
    #[error("{0}")]
    Api(Box<ApiError>),
}

impl From<ApiError> for SdkError {
    fn from(value: ApiError) -> Self {
        Self::Api(Box::new(value))
    }
}

impl SdkError {
    pub(crate) fn client(code: &'static str, message: impl Into<String>) -> Self {
        Self::Client {
            code,
            request_id: String::new(),
            message: message.into(),
        }
    }

    pub(crate) fn client_with_request_id(
        code: &'static str,
        request_id: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self::Client {
            code,
            request_id: request_id.into(),
            message: message.into(),
        }
    }

    pub fn code(&self) -> &str {
        match self {
            Self::Client { code, .. } => code,
            Self::Api(api) => &api.code,
        }
    }

    pub fn request_id(&self) -> &str {
        match self {
            Self::Client { request_id, .. } => request_id,
            Self::Api(api) => &api.request_id,
        }
    }

    pub fn as_api_error(&self) -> Option<&ApiError> {
        match self {
            Self::Api(api) => Some(api.as_ref()),
            Self::Client { .. } => None,
        }
    }
}

pub(crate) fn parse_connect_error_details(
    body: &serde_json::Map<String, Value>,
) -> (Vec<ConnectErrorDetail>, Option<ConnectErrorInfo>) {
    let Some(raw_details) = body.get("details").and_then(Value::as_array) else {
        return (Vec::new(), None);
    };
    let mut details = Vec::with_capacity(raw_details.len());
    let mut error_info = None;
    for raw in raw_details {
        let Some(obj) = raw.as_object() else {
            continue;
        };
        let Some(detail_type) = obj.get("type").and_then(Value::as_str) else {
            continue;
        };
        if detail_type.is_empty() {
            continue;
        }
        let Some(encoded) = obj.get("value").and_then(Value::as_str) else {
            continue;
        };
        let Ok(value) = decode_base64_any(encoded) else {
            continue;
        };
        if error_info.is_none()
            && (detail_type == "google.rpc.ErrorInfo"
                || detail_type.ends_with("/google.rpc.ErrorInfo"))
            && let Some(decoded) = decode_error_info(&value)
        {
            error_info = Some(decoded);
        }
        details.push(ConnectErrorDetail {
            detail_type: detail_type.to_string(),
            value,
        });
    }
    (details, error_info)
}

fn decode_base64_any(encoded: &str) -> Result<Vec<u8>, base64::DecodeError> {
    STANDARD_NO_PAD
        .decode(encoded)
        .or_else(|_| STANDARD.decode(encoded))
        .or_else(|_| URL_SAFE_NO_PAD.decode(encoded))
        .or_else(|_| URL_SAFE.decode(encoded))
}

fn consume_varint(input: &mut &[u8]) -> Option<u64> {
    let mut value: u64 = 0;
    let mut shift = 0u32;
    for _ in 0..10 {
        let (&byte, rest) = input.split_first()?;
        *input = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if (byte & 0x80) == 0 {
            return Some(value);
        }
        shift += 7;
    }
    None
}

fn consume_bytes<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::try_from(consume_varint(input)?).ok()?;
    if input.len() < len {
        return None;
    }
    let (slice, rest) = input.split_at(len);
    *input = rest;
    Some(slice)
}

fn skip_field(wire_type: u64, input: &mut &[u8]) -> Option<()> {
    match wire_type {
        0 => {
            consume_varint(input)?;
        }
        1 => {
            if input.len() < 8 {
                return None;
            }
            *input = &input[8..];
        }
        2 => {
            consume_bytes(input)?;
        }
        5 => {
            if input.len() < 4 {
                return None;
            }
            *input = &input[4..];
        }
        _ => return None,
    }
    Some(())
}

pub(crate) fn decode_error_info(mut raw: &[u8]) -> Option<ConnectErrorInfo> {
    let mut info = ConnectErrorInfo {
        reason: String::new(),
        domain: String::new(),
        metadata: BTreeMap::new(),
    };
    while !raw.is_empty() {
        let tag = consume_varint(&mut raw)?;
        let field_number = tag >> 3;
        let wire_type = tag & 0x7;
        match (field_number, wire_type) {
            (1, 2) => {
                let bytes = consume_bytes(&mut raw)?;
                info.reason = String::from_utf8_lossy(bytes).into_owned();
            }
            (2, 2) => {
                let bytes = consume_bytes(&mut raw)?;
                info.domain = String::from_utf8_lossy(bytes).into_owned();
            }
            (3, 2) => {
                let entry_bytes = consume_bytes(&mut raw)?;
                let (k, v) = decode_string_map_entry(entry_bytes)?;
                info.metadata.insert(k, v);
            }
            _ => skip_field(wire_type, &mut raw)?,
        }
    }
    if info.reason.is_empty() && info.domain.is_empty() && info.metadata.is_empty() {
        return None;
    }
    Some(info)
}

fn decode_string_map_entry(mut raw: &[u8]) -> Option<(String, String)> {
    let mut key = String::new();
    let mut val = String::new();
    while !raw.is_empty() {
        let tag = consume_varint(&mut raw)?;
        let field_number = tag >> 3;
        let wire_type = tag & 0x7;
        match (field_number, wire_type) {
            (1, 2) => {
                let bytes = consume_bytes(&mut raw)?;
                key = String::from_utf8_lossy(bytes).into_owned();
            }
            (2, 2) => {
                let bytes = consume_bytes(&mut raw)?;
                val = String::from_utf8_lossy(bytes).into_owned();
            }
            _ => skip_field(wire_type, &mut raw)?,
        }
    }
    if key.is_empty() {
        return None;
    }
    Some((key, val))
}

pub(crate) fn redact_text(value: &str, redactions: &[&str]) -> String {
    let mut out = value.to_string();
    for secret in redactions {
        if !secret.is_empty() {
            out = out.replace(secret, "[REDACTED]");
        }
    }
    out
}

pub(crate) fn sanitize_text(value: &str, max_bytes: usize) -> String {
    let mut out = String::with_capacity(value.len().min(max_bytes));
    for ch in value.chars() {
        let safe = if ch.is_control() { ' ' } else { ch };
        if out.len() + safe.len_utf8() > max_bytes {
            break;
        }
        out.push(safe);
    }
    out.trim().to_string()
}

pub(crate) fn sanitize_connect_code(value: &str) -> String {
    let lowered = value.trim().to_ascii_lowercase();
    if lowered.is_empty()
        || lowered.len() > 64
        || !lowered.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
    {
        return String::new();
    }
    lowered
}

pub(crate) fn redact_error_info(
    info: Option<ConnectErrorInfo>,
    redactions: &[&str],
) -> Option<ConnectErrorInfo> {
    let info = info?;
    let mut metadata = BTreeMap::new();
    for (k, v) in info.metadata {
        let rk = sanitize_text(&redact_text(&k, redactions), 256);
        let rv = sanitize_text(&redact_text(&v, redactions), 4096);
        metadata.insert(rk, rv);
    }
    Some(ConnectErrorInfo {
        reason: sanitize_text(&redact_text(&info.reason, redactions), 256),
        domain: sanitize_text(&redact_text(&info.domain, redactions), 256),
        metadata,
    })
}

pub(crate) fn redact_connect_details(
    details: Vec<ConnectErrorDetail>,
    redactions: &[&str],
) -> Vec<ConnectErrorDetail> {
    let mut out = Vec::with_capacity(details.len());
    for mut detail in details {
        let leaks_secret = redactions.iter().any(|secret| {
            !secret.is_empty()
                && detail
                    .value
                    .windows(secret.len())
                    .any(|w| w == secret.as_bytes())
        });
        if leaks_secret {
            continue;
        }
        detail.detail_type = sanitize_text(&redact_text(&detail.detail_type, redactions), 512);
        out.push(detail);
    }
    out
}
