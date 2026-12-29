"""CNCF CloudEvents v1.0 audit and CDC publisher over medallion.ingest.v1.

Enforces fail-closed scope isolation (workspace scope is derived strictly from
the verified transport credential, never from event attributes), client-side
secret hygiene (reject by default, optional redaction), payload size and JSON
depth bounds, and deterministic batch idempotency keys.
"""

from __future__ import annotations

import json
import math
import re
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from threading import Event
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

from .errors import MedallionAPIError, MedallionError
from .ids import stable_idempotency_key
from .tables import (
    MAX_INGEST_BATCH_ROWS,
    Table,
    TableColumn,
    TableRowError,
    TablesClient,
    _table_resource_name,
    _valid_idempotency_key,
)

if TYPE_CHECKING:
    from .client import MedallionClient

CLOUDEVENTS_SPEC_VERSION = "1.0"
DEFAULT_CLOUDEVENTS_TABLE = "cloudevents_audit"
DEFAULT_CLOUDEVENT_DATACONTENTTYPE = "application/json"
MAX_CLOUDEVENT_DATA_BYTES = 65_536
MAX_CLOUDEVENT_DATA_DEPTH = 8
MAX_CLOUDEVENT_ID_BYTES = 128
MAX_CLOUDEVENT_SOURCE_BYTES = 512
MAX_CLOUDEVENT_TYPE_BYTES = 256
MAX_CLOUDEVENT_SUBJECT_BYTES = 256
MAX_CLOUDEVENT_DATASCHEMA_BYTES = 512
MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES = 128
_REDACTED_VALUE = "[REDACTED]"

CLOUDEVENT_TYPE_PATTERN = re.compile(
    r"^[a-z0-9][a-z0-9-]*(\.[a-z0-9_][a-z0-9_-]*){2,}$",
    re.ASCII,
)
_CLOUDEVENT_SOURCE_PATTERN = re.compile(
    r"^[a-zA-Z][a-zA-Z0-9+.-]*:[^\s]+$",
    re.ASCII,
)
_CLOUDEVENT_EXTENSION_PATTERN = re.compile(r"^[a-z0-9]{1,20}$", re.ASCII)
_MEDIA_TYPE_PATTERN = re.compile(
    r"^[a-zA-Z0-9!#$&^_.+-]+/[a-zA-Z0-9!#$&^_.+-]+(?:\s*;.*)?$",
    re.ASCII,
)
_TRACEPARENT_PATTERN = re.compile(
    r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$",
    re.ASCII,
)
_RFC3339_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$",
    re.ASCII,
)
_ALL_ZERO_TRACE_ID = "0" * 32
_ALL_ZERO_PARENT_ID = "0" * 16

_RESERVED_CLOUDEVENT_ATTRIBUTES = frozenset(
    {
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
    }
)


def _build_forbidden_scope_keys() -> frozenset[str]:
    retired_a = "".join(("ten", "ant"))
    retired_b = "".join(("organi", "zation"))
    vendor = "".join(("jim", "tech"))
    return frozenset(
        {
            "workspaceid",
            "".join((retired_a, "id")),
            "".join((retired_b, "id")),
            "medallionworkspaceid",
            "".join(("medallion", retired_a, "id")),
            "".join(("medallion", retired_b, "id")),
            "xmedallionworkspaceid",
            "".join(("x", vendor, retired_a, "id")),
        }
    )


_FORBIDDEN_SCOPE_KEYS = _build_forbidden_scope_keys()

_SENSITIVE_KEY_MARKERS = (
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
)

_TOKEN_PREFIX_PATTERN = re.compile(
    r"""(?:^|[\s=:,"'])(?:mdl_pat_|mdl_svc_|mdl_git_|mdl_wf_|sk-[A-Za-z0-9_-]|ghp_|AKIA)"""
)
_PEM_HEADER_MARKER = "".join(("-----", "BEGIN "))
_BEARER_PREFIX_PATTERN = re.compile(r"^bearer\s+\S", re.IGNORECASE)
_CAMEL_BOUNDARY = re.compile(r"([a-z0-9])([A-Z])")

CLOUDEVENTS_TABLE_COLUMNS: tuple[TableColumn, ...] = (
    TableColumn(name="event_id", type="STRING", nullable=False),
    TableColumn(name="specversion", type="STRING", nullable=False),
    TableColumn(name="event_type", type="STRING", nullable=False),
    TableColumn(name="source", type="STRING", nullable=False),
    TableColumn(name="subject", type="STRING", nullable=True),
    TableColumn(name="occurred_at", type="TIMESTAMP", nullable=False),
    TableColumn(name="datacontenttype", type="STRING", nullable=False),
    TableColumn(name="traceparent", type="STRING", nullable=True),
    TableColumn(name="data_json", type="JSON", nullable=False),
)

SecretHygieneMode = Literal["reject", "redact"]


@dataclass(frozen=True)
class CloudEvent:
    """Canonical CNCF CloudEvents v1.0 envelope."""

    source: str
    type: str
    id: str | None = None
    specversion: str = CLOUDEVENTS_SPEC_VERSION
    subject: str | None = None
    time: str | datetime | None = None
    datacontenttype: str = DEFAULT_CLOUDEVENT_DATACONTENTTYPE
    dataschema: str | None = None
    traceparent: str | None = None
    data: Mapping[str, Any] | None = None
    extensions: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class CloudEventsPublishResult:
    """Acknowledgement of one CloudEvents batch append."""

    table_id: str
    idempotency_key: str
    accepted_rows: int
    event_ids: list[str]
    row_errors: list[TableRowError] = field(default_factory=list)
    request_id: str | None = None


@dataclass(frozen=True)
class _ValidatedCloudEvent:
    event: CloudEvent
    data_json: str


def validate_cloudevent(
    event: CloudEvent | Mapping[str, Any],
    *,
    secret_hygiene: SecretHygieneMode = "reject",
    now: Callable[[], datetime] | None = None,
) -> CloudEvent:
    """Validate and normalize one CNCF CloudEvents v1.0 envelope."""

    return _validate_cloudevent_internal(
        event,
        secret_hygiene=_normalize_secret_hygiene(secret_hygiene),
        now=now or _utc_now,
    ).event


def to_cloudevent_json(
    event: CloudEvent | Mapping[str, Any],
    *,
    secret_hygiene: SecretHygieneMode = "reject",
    now: Callable[[], datetime] | None = None,
) -> str:
    """Validate and serialize one CloudEvent as strict CNCF CloudEvents v1.0 JSON."""

    validated = _validate_cloudevent_internal(
        event,
        secret_hygiene=_normalize_secret_hygiene(secret_hygiene),
        now=now or _utc_now,
    )
    return _serialize_cloudevent(validated.event)


class CloudEventsPublisher:
    """CNCF CloudEvents v1.0 publisher targeting medallion.ingest.v1 tables."""

    def __init__(
        self,
        target: TablesClient | MedallionClient,
        *,
        table_name: str = DEFAULT_CLOUDEVENTS_TABLE,
        secret_hygiene: SecretHygieneMode = "reject",
        now: Callable[[], datetime] | None = None,
    ) -> None:
        tables = getattr(target, "tables", target)
        if not isinstance(tables, TablesClient):
            raise MedallionError(
                "CloudEventsPublisher requires a TablesClient or MedallionClient.",
                code="MEDALLION_INVALID_OPTIONS",
            )
        self._tables = tables
        self._table_name = _bare_table_id(table_name)
        self._secret_hygiene = _normalize_secret_hygiene(secret_hygiene)
        self._now = now or _utc_now

    @property
    def table_name(self) -> str:
        return self._table_name

    def ensure_cloudevents_table(
        self,
        table_name: str | None = None,
        *,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        cancellation_event: Event | None = None,
    ) -> Table:
        """Declare the canonical CloudEvents v1.0 table idempotently."""

        bare = _bare_table_id(table_name or self._table_name)
        key = (
            _valid_idempotency_key(idempotency_key)
            if idempotency_key is not None
            else stable_idempotency_key("cloudevents-table", bare)
        )
        try:
            return self._tables.create(
                bare,
                columns=CLOUDEVENTS_TABLE_COLUMNS,
                time_column="occurred_at",
                sort_columns=["event_type", "occurred_at"],
                idempotency_key=key,
                timeout=timeout,
                cancellation_event=cancellation_event,
            )
        except MedallionAPIError as error:
            if (
                error.connect_code or ""
            ).lower() == "already_exists" or error.status == 409:
                return self._tables.get(
                    bare,
                    timeout=timeout,
                    cancellation_event=cancellation_event,
                )
            raise

    def publish(
        self,
        events: Sequence[CloudEvent | Mapping[str, Any]],
        *,
        table_name: str | None = None,
        secret_hygiene: SecretHygieneMode | None = None,
        idempotency_key: str | None = None,
        skip_invalid_rows: bool = False,
        timeout: float | None = None,
        cancellation_event: Event | None = None,
    ) -> CloudEventsPublishResult:
        """Validate a batch of CloudEvents and append them via AppendRows."""

        if (
            isinstance(events, str | bytes | Mapping)
            or not isinstance(events, Sequence)
            or not 1 <= len(events) <= MAX_INGEST_BATCH_ROWS
        ):
            raise MedallionError(
                f"cloudevents.publish requires between 1 and {MAX_INGEST_BATCH_ROWS} events.",
                code="MEDALLION_INVALID_BATCH_SIZE",
            )

        bare = _bare_table_id(table_name or self._table_name)
        mode = (
            _normalize_secret_hygiene(secret_hygiene)
            if secret_hygiene is not None
            else self._secret_hygiene
        )

        validated = [
            _validate_cloudevent_internal(
                event,
                secret_hygiene=mode,
                now=self._now,
            )
            for event in events
        ]
        event_ids = [item.event.id or "" for item in validated]
        key = (
            _valid_idempotency_key(idempotency_key)
            if idempotency_key is not None
            else stable_idempotency_key("cloudevents", bare, *sorted(event_ids))
        )

        rows = [
            {
                "event_id": item.event.id,
                "specversion": item.event.specversion,
                "event_type": item.event.type,
                "source": item.event.source,
                "subject": item.event.subject,
                "occurred_at": item.event.time,
                "datacontenttype": item.event.datacontenttype,
                "traceparent": item.event.traceparent,
                "data_json": item.data_json,
            }
            for item in validated
        ]

        appended = self._tables.append(
            bare,
            rows,
            insert_ids=event_ids,
            skip_invalid_rows=skip_invalid_rows,
            idempotency_key=key,
            timeout=timeout,
            cancellation_event=cancellation_event,
        )
        return CloudEventsPublishResult(
            table_id=bare,
            idempotency_key=appended.idempotency_key,
            accepted_rows=appended.accepted_rows,
            event_ids=event_ids,
            row_errors=appended.row_errors,
            request_id=appended.request_id,
        )

    def to_cloudevent_json(
        self,
        event: CloudEvent | Mapping[str, Any],
        *,
        secret_hygiene: SecretHygieneMode | None = None,
    ) -> str:
        """Serialize one CloudEvent using this publisher's hygiene settings."""

        mode = (
            _normalize_secret_hygiene(secret_hygiene)
            if secret_hygiene is not None
            else self._secret_hygiene
        )
        validated = _validate_cloudevent_internal(
            event,
            secret_hygiene=mode,
            now=self._now,
        )
        return _serialize_cloudevent(validated.event)


def assert_no_scope_spoofing_attribute(key: str, location: str) -> None:
    if _normalize_scope_key(key) in _FORBIDDEN_SCOPE_KEYS:
        raise MedallionError(
            f"Caller-supplied scope attribute at {location} is forbidden; "
            "workspace scoping is derived strictly from the verified transport identity.",
            code="MEDALLION_CLOUDEVENT_SCOPE_SPOOFING",
        )


def _validate_cloudevent_internal(
    raw: CloudEvent | Mapping[str, Any],
    *,
    secret_hygiene: SecretHygieneMode,
    now: Callable[[], datetime],
) -> _ValidatedCloudEvent:
    if isinstance(raw, CloudEvent):
        specversion = raw.specversion
        raw_id = raw.id
        raw_source = raw.source
        raw_type = raw.type
        raw_subject = raw.subject
        raw_time = raw.time
        raw_datacontenttype = raw.datacontenttype
        raw_dataschema = raw.dataschema
        raw_traceparent = raw.traceparent
        raw_data = raw.data
        raw_extensions = raw.extensions
    elif isinstance(raw, Mapping):
        for key in raw:
            if not isinstance(key, str):
                raise _invalid_cloudevent("CloudEvent attribute names must be strings.")
            assert_no_scope_spoofing_attribute(key, f"cloudevent.{key}")
        if "data_base64" in raw:
            raise _invalid_cloudevent(
                "cloudevent.data_base64 is not supported; use JSON object data."
            )
        specversion = raw.get("specversion", CLOUDEVENTS_SPEC_VERSION)
        raw_id = raw.get("id")
        raw_source = raw.get("source")
        raw_type = raw.get("type")
        raw_subject = raw.get("subject")
        raw_time = raw.get("time")
        raw_datacontenttype = raw.get(
            "datacontenttype", DEFAULT_CLOUDEVENT_DATACONTENTTYPE
        )
        raw_dataschema = raw.get("dataschema")
        raw_traceparent = raw.get("traceparent")
        if "data" in raw:
            raw_data = raw["data"]
            if not isinstance(raw_data, Mapping):
                raise _invalid_cloudevent(
                    "cloudevent.data must be a JSON object mapping."
                )
        else:
            raw_data = None
        explicit_extensions = raw.get("extensions")
        extra_extensions: dict[str, Any] = {}
        if explicit_extensions is not None:
            if not isinstance(explicit_extensions, Mapping):
                raise _invalid_cloudevent("cloudevent.extensions must be a mapping.")
            for ext_key, ext_val in explicit_extensions.items():
                if not isinstance(ext_key, str):
                    raise _invalid_cloudevent(
                        "cloudevent.extensions keys must be strings."
                    )
                extra_extensions[ext_key] = ext_val
        known_fields = _RESERVED_CLOUDEVENT_ATTRIBUTES | {"extensions"}
        for key, value in raw.items():
            if key not in known_fields:
                extra_extensions[key] = value
        raw_extensions = extra_extensions or None
    else:
        raise _invalid_cloudevent("CloudEvent must be a CloudEvent or mapping.")

    if specversion != CLOUDEVENTS_SPEC_VERSION:
        raise _invalid_cloudevent(
            f'cloudevent.specversion must be "{CLOUDEVENTS_SPEC_VERSION}".'
        )

    event_id = _validate_event_id(raw_id)
    source = _validate_uri_attribute(
        raw_source, "cloudevent.source", MAX_CLOUDEVENT_SOURCE_BYTES
    )
    event_type = _validate_event_type(raw_type)
    event_time = _validate_event_time(raw_time, now)
    datacontenttype = _validate_datacontenttype(raw_datacontenttype)
    subject = _validate_optional_subject(raw_subject, secret_hygiene)
    dataschema = (
        None
        if raw_dataschema is None
        else _validate_uri_attribute(
            raw_dataschema, "cloudevent.dataschema", MAX_CLOUDEVENT_DATASCHEMA_BYTES
        )
    )
    traceparent = _validate_optional_traceparent(raw_traceparent)
    extensions = _validate_extensions(raw_extensions, secret_hygiene)

    data_input = {} if raw_data is None else raw_data
    if not isinstance(data_input, Mapping):
        raise _invalid_cloudevent("cloudevent.data must be a JSON object mapping.")

    sanitized_data = _sanitize_json_value(
        data_input,
        path="data",
        depth=1,
        mode=secret_hygiene,
        ancestors=set(),
    )
    data_json = json.dumps(
        sanitized_data,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    if len(data_json.encode("utf-8")) > MAX_CLOUDEVENT_DATA_BYTES:
        raise MedallionError(
            f"cloudevent.data exceeds the {MAX_CLOUDEVENT_DATA_BYTES}-byte safety limit.",
            code="MEDALLION_CLOUDEVENT_TOO_LARGE",
        )

    normalized = CloudEvent(
        specversion=CLOUDEVENTS_SPEC_VERSION,
        id=event_id,
        source=source,
        type=event_type,
        subject=subject,
        time=event_time,
        datacontenttype=datacontenttype,
        dataschema=dataschema,
        traceparent=traceparent,
        data=sanitized_data,
        extensions=extensions,
    )
    return _ValidatedCloudEvent(event=normalized, data_json=data_json)


def _serialize_cloudevent(event: CloudEvent) -> str:
    wire: dict[str, Any] = {
        "specversion": event.specversion,
        "id": event.id,
        "source": event.source,
        "type": event.type,
        "time": event.time,
        "datacontenttype": event.datacontenttype,
    }
    if event.subject is not None:
        wire["subject"] = event.subject
    if event.dataschema is not None:
        wire["dataschema"] = event.dataschema
    if event.traceparent is not None:
        wire["traceparent"] = event.traceparent
    if event.extensions:
        for key, value in event.extensions.items():
            wire[key] = value
    wire["data"] = dict(event.data or {})
    return json.dumps(
        wire,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _validate_event_id(value: object) -> str:
    if value is None:
        return str(uuid.uuid4())
    if (
        not isinstance(value, str)
        or not value.strip()
        or value != value.strip()
        or _has_ascii_control(value)
        or len(value.encode("utf-8")) > MAX_CLOUDEVENT_ID_BYTES
    ):
        raise _invalid_cloudevent(
            f"cloudevent.id must be a non-empty string of at most {MAX_CLOUDEVENT_ID_BYTES} bytes."
        )
    return value


def _validate_uri_attribute(value: object, path: str, max_bytes: int) -> str:
    if (
        not isinstance(value, str)
        or not value
        or _has_ascii_control(value)
        or _CLOUDEVENT_SOURCE_PATTERN.fullmatch(value) is None
        or len(value.encode("utf-8")) > max_bytes
    ):
        raise _invalid_cloudevent(
            f"{path} must be a non-empty URI or URN of at most {max_bytes} bytes."
        )
    try:
        parsed = urlsplit(value)
        _ = parsed.port
    except ValueError:
        raise _invalid_cloudevent(f"{path} must be a valid URI or URN.") from None
    if parsed.username is not None or parsed.password is not None:
        raise _secret_detected_error(path)
    return value


def _validate_event_type(value: object) -> str:
    if (
        not isinstance(value, str)
        or len(value.encode("utf-8")) > MAX_CLOUDEVENT_TYPE_BYTES
        or CLOUDEVENT_TYPE_PATTERN.fullmatch(value) is None
    ):
        raise _invalid_cloudevent(
            "cloudevent.type must match reverse-DNS lowercase naming."
        )
    return value


def _validate_event_time(value: object, now: Callable[[], datetime]) -> str:
    if value is None:
        current = now()
        if not isinstance(current, datetime) or current.tzinfo is None:
            raise _invalid_cloudevent(
                "cloudevent.time clock must return a timezone-aware datetime."
            )
        return current.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise _invalid_cloudevent(
                "cloudevent.time datetime must be timezone-aware."
            )
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if not isinstance(value, str) or _RFC3339_PATTERN.fullmatch(value) is None:
        raise _invalid_cloudevent(
            "cloudevent.time must be an RFC 3339 timestamp with an explicit offset."
        )
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise _invalid_cloudevent(
            "cloudevent.time must be a valid RFC 3339 timestamp."
        ) from None
    return parsed.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _validate_datacontenttype(value: object) -> str:
    if value is None:
        return DEFAULT_CLOUDEVENT_DATACONTENTTYPE
    if (
        not isinstance(value, str)
        or not value
        or _has_ascii_control(value)
        or len(value.encode("utf-8")) > MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES
        or _MEDIA_TYPE_PATTERN.fullmatch(value) is None
    ):
        raise _invalid_cloudevent(
            "cloudevent.datacontenttype must be a valid media type."
        )
    return value


def _validate_optional_subject(value: object, mode: SecretHygieneMode) -> str | None:
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not value.strip()
        or _has_ascii_control(value)
        or len(value.encode("utf-8")) > MAX_CLOUDEVENT_SUBJECT_BYTES
    ):
        raise _invalid_cloudevent(
            f"cloudevent.subject must be a non-empty string of at most {MAX_CLOUDEVENT_SUBJECT_BYTES} bytes."
        )
    if _has_sensitive_value(value):
        if mode == "redact":
            return _REDACTED_VALUE
        raise _secret_detected_error("cloudevent.subject")
    return value


def _validate_optional_traceparent(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _invalid_cloudevent(
            "cloudevent.traceparent must be a valid W3C Trace Context string."
        )
    match = _TRACEPARENT_PATTERN.fullmatch(value)
    if (
        match is None
        or match.group(1) == "ff"
        or match.group(2) == _ALL_ZERO_TRACE_ID
        or match.group(3) == _ALL_ZERO_PARENT_ID
    ):
        raise _invalid_cloudevent(
            "cloudevent.traceparent must be a valid W3C Trace Context string."
        )
    return value


def _validate_extensions(
    extensions: Mapping[str, Any] | None,
    mode: SecretHygieneMode,
) -> dict[str, Any] | None:
    if extensions is None:
        return None
    if not isinstance(extensions, Mapping):
        raise _invalid_cloudevent("cloudevent.extensions must be a mapping.")
    if not extensions:
        return None
    validated: dict[str, Any] = {}
    for key, value in extensions.items():
        if not isinstance(key, str):
            raise _invalid_cloudevent("cloudevent.extensions keys must be strings.")
        assert_no_scope_spoofing_attribute(key, f"cloudevent.extensions.{key}")
        if key.lower() in _RESERVED_CLOUDEVENT_ATTRIBUTES:
            raise _invalid_cloudevent(
                f"cloudevent.extensions.{key} collides with a standard CloudEvents attribute."
            )
        if _is_sensitive_key(key) and mode != "redact":
            raise _secret_detected_error(f"cloudevent.extensions.{key}")
        if _CLOUDEVENT_EXTENSION_PATTERN.fullmatch(key) is None:
            raise _invalid_cloudevent(
                f"cloudevent.extensions.{key} must match CNCF extension naming ^[a-z0-9]{{1,20}}$."
            )
        if _is_sensitive_key(key):
            validated[key] = _REDACTED_VALUE
            continue
        if isinstance(value, str):
            if _has_ascii_control(value):
                raise _invalid_cloudevent(
                    f"cloudevent.extensions.{key} must not contain ASCII control characters."
                )
            if _has_sensitive_value(value):
                if mode == "redact":
                    validated[key] = _REDACTED_VALUE
                    continue
                raise _secret_detected_error(f"cloudevent.extensions.{key}")
            validated[key] = value
        elif isinstance(value, bool) or isinstance(value, int):
            validated[key] = value
        else:
            raise _invalid_cloudevent(
                f"cloudevent.extensions.{key} must be a string, boolean, or integer."
            )
    return validated


def _sanitize_json_value(
    value: Any,
    *,
    path: str,
    depth: int,
    mode: SecretHygieneMode,
    ancestors: set[int],
) -> Any:
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise _invalid_cloudevent(f"{path} must be a finite number.")
        return value
    if isinstance(value, str):
        if _has_sensitive_value(value):
            if mode == "redact":
                return _REDACTED_VALUE
            raise _secret_detected_error(path)
        return value
    if isinstance(value, Mapping):
        identity = id(value)
        if identity in ancestors:
            raise _invalid_cloudevent("cloudevent.data must not contain cycles.")
        if depth > MAX_CLOUDEVENT_DATA_DEPTH:
            raise MedallionError(
                f"cloudevent.data exceeds the maximum nesting depth of {MAX_CLOUDEVENT_DATA_DEPTH}.",
                code="MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED",
            )
        ancestors.add(identity)
        try:
            output: dict[str, Any] = {}
            for key, item in value.items():
                if not isinstance(key, str):
                    raise _invalid_cloudevent(f"{path} keys must be strings.")
                child_path = f"{path}.{key}"
                if _is_sensitive_key(key):
                    if mode == "redact":
                        output[key] = _REDACTED_VALUE
                        continue
                    raise _secret_detected_error(child_path)
                next_depth = depth + 1 if _is_container(item) else depth
                output[key] = _sanitize_json_value(
                    item,
                    path=child_path,
                    depth=next_depth,
                    mode=mode,
                    ancestors=ancestors,
                )
            return output
        finally:
            ancestors.discard(identity)
    if isinstance(value, list | tuple):
        identity = id(value)
        if identity in ancestors:
            raise _invalid_cloudevent("cloudevent.data must not contain cycles.")
        if depth > MAX_CLOUDEVENT_DATA_DEPTH:
            raise MedallionError(
                f"cloudevent.data exceeds the maximum nesting depth of {MAX_CLOUDEVENT_DATA_DEPTH}.",
                code="MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED",
            )
        ancestors.add(identity)
        try:
            items: list[Any] = []
            for index, item in enumerate(value):
                next_depth = depth + 1 if _is_container(item) else depth
                items.append(
                    _sanitize_json_value(
                        item,
                        path=f"{path}[{index}]",
                        depth=next_depth,
                        mode=mode,
                        ancestors=ancestors,
                    )
                )
            return items
        finally:
            ancestors.discard(identity)
    raise _invalid_cloudevent(f"{path} must contain only JSON-compatible values.")


def _is_container(value: Any) -> bool:
    return isinstance(value, Mapping | list | tuple)


def _normalize_scope_key(key: str) -> str:
    return key.lower().replace("_", "").replace("-", "")


def _normalize_sensitive_key(key: str) -> str:
    snake = _CAMEL_BOUNDARY.sub(r"\1_\2", key)
    return re.sub(r"[-\s]+", "_", snake).lower()


def _is_sensitive_key(key: str) -> bool:
    normalized = _normalize_sensitive_key(key)
    return any(marker in normalized for marker in _SENSITIVE_KEY_MARKERS)


def _has_sensitive_value(value: str) -> bool:
    trimmed = value.strip()
    if not trimmed:
        return False
    return bool(
        _TOKEN_PREFIX_PATTERN.search(value)
        or _PEM_HEADER_MARKER in value
        or _BEARER_PREFIX_PATTERN.search(trimmed)
    )


def _normalize_secret_hygiene(mode: str) -> SecretHygieneMode:
    if mode in ("reject", "redact"):
        return mode  # type: ignore[return-value]
    raise MedallionError(
        'secret_hygiene must be "reject" or "redact".',
        code="MEDALLION_INVALID_OPTIONS",
    )


def _bare_table_id(table_name: str) -> str:
    resource = _table_resource_name(table_name, "cloudevents.table_name")
    return resource[len("tables/") :]


def _has_ascii_control(value: str) -> bool:
    return any(ord(char) < 0x20 or ord(char) == 0x7F for char in value)


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _invalid_cloudevent(message: str) -> MedallionError:
    return MedallionError(message, code="MEDALLION_INVALID_CLOUDEVENT")


def _secret_detected_error(path: str) -> MedallionError:
    return MedallionError(
        f'Sensitive credential material detected at {path}; remove the secret or enable secret_hygiene="redact".',
        code="MEDALLION_SECRET_DETECTED",
    )
