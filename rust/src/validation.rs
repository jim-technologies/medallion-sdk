use std::net::IpAddr;
use std::time::Duration;

use url::Url;

use crate::errors::SdkError;
use crate::types::RetryConfig;

pub(crate) const MAX_IDEMPOTENCY_KEY_BYTES: usize = 255;
pub(crate) const MAX_QUERY_BYTES: usize = 262_144;
pub(crate) const MAX_RETRY_ATTEMPTS: u32 = 5;
pub(crate) const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(5);

pub(crate) fn validate_base_url(raw: &str) -> Result<String, SdkError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "base URL is required",
        ));
    }
    if trimmed.contains('#') {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "base URL must be an HTTPS origin (or loopback HTTP) without credentials, path, query, or fragment",
        ));
    }
    let parsed = Url::parse(trimmed).map_err(|_| {
        SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "base URL must be an HTTPS origin (or loopback HTTP) without credentials, path, query, or fragment",
        )
    })?;
    let scheme_ok = match parsed.scheme() {
        "https" => true,
        "http" => is_loopback_host(parsed.host_str().unwrap_or("")),
        _ => false,
    };
    let path_ok = parsed.path().is_empty() || parsed.path() == "/";
    if !scheme_ok
        || parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || !path_ok
        || parsed.query().is_some()
        || trimmed.contains('?')
        || parsed.fragment().is_some()
    {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "base URL must be an HTTPS origin (or loopback HTTP) without credentials, path, query, or fragment",
        ));
    }
    Ok(trimmed.trim_end_matches('/').to_string())
}

fn is_loopback_host(host: &str) -> bool {
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<IpAddr>() {
        Ok(IpAddr::V4(v4)) => v4.is_loopback(),
        Ok(IpAddr::V6(v6)) => v6.is_loopback(),
        Err(_) => false,
    }
}

pub(crate) fn validate_workspace_id(value: &str) -> Result<(), SdkError> {
    if value.is_empty() {
        return Err(SdkError::client(
            "MEDALLION_MISSING_WORKSPACE_ID",
            "workspace ID is required",
        ));
    }
    if !is_canonical_workspace_id(value) {
        return Err(SdkError::client(
            "MEDALLION_INVALID_WORKSPACE_ID",
            "workspace ID must match ws_[26 canonical base32 characters]",
        ));
    }
    Ok(())
}

pub(crate) fn is_canonical_workspace_id(value: &str) -> bool {
    let Some(suffix) = value.strip_prefix("ws_") else {
        return false;
    };
    suffix.len() == 26 && suffix.bytes().all(is_crockford_base32_lower)
}

fn is_crockford_base32_lower(b: u8) -> bool {
    matches!(
        b,
        b'0'..=b'9' | b'a'..=b'h' | b'j'..=b'k' | b'm'..=b'n' | b'p'..=b't' | b'v'..=b'z'
    )
}

pub(crate) fn validate_header_value(value: &str, name: &str) -> Result<(), SdkError> {
    if value.trim().is_empty() {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            format!("{name} is required"),
        ));
    }
    if value.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            format!("{name} contains invalid header characters"),
        ));
    }
    Ok(())
}

pub(crate) fn normalize_retry_config(mut cfg: RetryConfig) -> Result<RetryConfig, SdkError> {
    if cfg.max_attempts > MAX_RETRY_ATTEMPTS {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "retry max attempts must be between 0 and 5",
        ));
    }
    if !cfg.jitter_ratio.is_finite() || !(0.0..=1.0).contains(&cfg.jitter_ratio) {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "retry jitter ratio must be between 0 and 1",
        ));
    }
    if cfg.max_attempts <= 1 {
        return Ok(RetryConfig {
            max_attempts: 1,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            jitter_ratio: 0.0,
        });
    }
    if cfg.initial_backoff.is_zero() {
        cfg.initial_backoff = Duration::from_millis(100);
    }
    if cfg.max_backoff.is_zero() {
        cfg.max_backoff = Duration::from_secs(2);
    }
    if cfg.jitter_ratio == 0.0 {
        cfg.jitter_ratio = 0.2;
    }
    if cfg.initial_backoff > cfg.max_backoff || cfg.max_backoff > MAX_RETRY_BACKOFF {
        return Err(SdkError::client(
            "MEDALLION_INVALID_OPTIONS",
            "retry backoff must be ordered and capped at 5 seconds",
        ));
    }
    Ok(cfg)
}

pub(crate) fn is_valid_table_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 || !bytes[0].is_ascii_lowercase() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

pub(crate) fn is_valid_table_name(value: &str) -> bool {
    value.strip_prefix("tables/").is_some_and(is_valid_table_id)
}

pub(crate) fn is_valid_query_name(value: &str) -> bool {
    let Some(suffix) = value.strip_prefix("queries/") else {
        return false;
    };
    suffix.len() == 26 && suffix.bytes().all(is_crockford_base32_lower)
}

pub(crate) fn validate_idempotency_key(key: &str) -> Result<(), SdkError> {
    if key.is_empty()
        || key.len() > MAX_IDEMPOTENCY_KEY_BYTES
        || key.bytes().any(|b| b <= 0x20 || b >= 0x7f)
    {
        return Err(SdkError::client(
            "MEDALLION_INVALID_IDEMPOTENCY_KEY",
            format!(
                "Idempotency-Key must be a printable ASCII string of at most {MAX_IDEMPOTENCY_KEY_BYTES} bytes"
            ),
        ));
    }
    Ok(())
}
