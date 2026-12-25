"""Thin edge compatibility adapters over medallion.ingest.v1 and CloudEvents.

* ``BigQueryCompatAdapter`` translates familiar ``insert_all`` and ``query``
  shapes directly onto canonical ``medallion.ingest.v1`` RPCs.
* ``TrackCompatAdapter`` translates Segment / analytics-style ``track`` and
  ``identify`` events into CNCF CloudEvents v1.0 published via
  ``CloudEventsPublisher``.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from threading import Event
from typing import TYPE_CHECKING, Any

from google.protobuf.json_format import MessageToDict

from medallion.ingest.v1 import ingest_pb2

from .cloudevents import (
    CLOUDEVENTS_SPEC_VERSION,
    CloudEvent,
    CloudEventsPublisher,
    CloudEventsPublishResult,
    SecretHygieneMode,
    assert_no_scope_spoofing_attribute,
)
from .errors import MedallionError
from .ids import stable_idempotency_key
from .tables import (
    MAX_INGEST_BATCH_ROWS,
    MAX_QUERY_POLLS,
    MAX_RESULT_PAGES,
    IngestClient,
    TableColumn,
    TableRowError,
    _invalid_ingest_response,
    _repeated_token,
    _require_succeeded,
    _server_timeout,
    _table_resource_name,
    _valid_idempotency_key,
)

if TYPE_CHECKING:
    from .client import MedallionClient

DEFAULT_TRACK_NAMESPACE = "io.jimtech.medallion"
DEFAULT_TRACK_SOURCE = "urn:jimtech:medallion-sdk"

_NAMESPACE_PATTERN = re.compile(
    r"^[a-z0-9][a-z0-9-]*(?:\.[a-z0-9][a-z0-9-]*)*$",
    re.ASCII,
)
_CAMEL_BOUNDARY = re.compile(r"([a-z0-9])([A-Z])")
_NON_ALNUM_RUN = re.compile(r"[^a-z0-9]+")
_MAX_NORMALIZED_EVENT_LENGTH = 128


@dataclass(frozen=True)
class BigQueryInsertAllResult:
    """Outcome of one BigQuery-style ``insert_all`` batch."""

    idempotency_key: str
    accepted_rows: int
    insert_errors: list[TableRowError] = field(default_factory=list)
    request_id: str | None = None


@dataclass(frozen=True)
class BigQueryQueryResult:
    """Materialized result of one BigQuery-style ``query`` call."""

    rows: list[dict[str, Any]]
    columns: list[TableColumn] = field(default_factory=list)
    total_rows: int = 0
    query_name: str | None = None
    dry_run: bool = False
    request_id: str | None = None


class BigQueryCompatAdapter:
    """Thin BigQuery-style adapter delegating directly to ``IngestClient``."""

    def __init__(self, target: IngestClient | MedallionClient) -> None:
        ingest = getattr(target, "ingest", target)
        if not isinstance(ingest, IngestClient):
            raise MedallionError(
                "BigQueryCompatAdapter requires an IngestClient or MedallionClient.",
                code="MEDALLION_INVALID_OPTIONS",
            )
        self._ingest = ingest

    def insert_all(
        self,
        table_id: str,
        rows: Sequence[Mapping[str, Any]],
        *,
        insert_ids: Sequence[str | None] | None = None,
        skip_invalid_rows: bool = False,
        idempotency_key: str | None = None,
        timeout: float | None = None,
        cancellation_event: Event | None = None,
    ) -> BigQueryInsertAllResult:
        """Map BigQuery ``insertAll`` onto ``ingest.append_rows`` with deterministic idempotency."""

        if (
            isinstance(rows, str | bytes | Mapping)
            or not isinstance(rows, Sequence)
            or not 1 <= len(rows) <= MAX_INGEST_BATCH_ROWS
        ):
            raise MedallionError(
                f"insert_all requires between 1 and {MAX_INGEST_BATCH_ROWS} JSON row mappings.",
                code="MEDALLION_INVALID_BATCH_SIZE",
            )
        if insert_ids is not None and len(insert_ids) != len(rows):
            raise MedallionError(
                "insert_all insert_ids must align one-to-one with rows.",
                code="MEDALLION_INVALID_ROW",
            )

        resource = _table_resource_name(table_id, "compat.insert_all.table_id")
        bare = resource[len("tables/") :]
        wire_rows: list[ingest_pb2.Row] = []
        canonical_rows: list[str] = []
        for index, row in enumerate(rows):
            if not isinstance(row, Mapping):
                raise MedallionError(
                    f"insert_all rows[{index}] must be a mapping of column values.",
                    code="MEDALLION_INVALID_ROW",
                )
            try:
                canonical = json.dumps(
                    dict(row),
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    allow_nan=False,
                )
                values = json.loads(canonical)
            except TypeError, ValueError:
                raise MedallionError(
                    f"insert_all rows[{index}] must be JSON serializable with finite numbers.",
                    code="MEDALLION_INVALID_ROW",
                ) from None
            canonical_rows.append(canonical)
            wire = ingest_pb2.Row()
            wire.json.update(values)
            insert_id = insert_ids[index] if insert_ids is not None else None
            if insert_id is not None:
                wire.insert_id = insert_id
            wire_rows.append(wire)

        key = (
            _valid_idempotency_key(idempotency_key)
            if idempotency_key is not None
            else _derive_insert_all_key(bare, canonical_rows, insert_ids)
        )
        request = ingest_pb2.AppendRowsRequest(
            table=resource,
            rows=wire_rows,
            skip_invalid_rows=skip_invalid_rows,
        )
        response, request_id = self._ingest.append_rows(
            request,
            idempotency_key=key,
            timeout=timeout,
            cancellation_event=cancellation_event,
        )
        return BigQueryInsertAllResult(
            idempotency_key=key,
            accepted_rows=response.accepted_rows,
            insert_errors=[
                TableRowError(
                    index=error.index,
                    code=error.error.code or None,
                    message=error.error.message or None,
                )
                for error in response.row_errors
            ],
            request_id=request_id,
        )

    def query(
        self,
        sql: str,
        *,
        server_timeout_ms: int | None = None,
        dry_run: bool = False,
        page_size: int | None = None,
        timeout: float | None = None,
        cancellation_event: Event | None = None,
    ) -> BigQueryQueryResult:
        """Map BigQuery ``query`` onto ``ingest.run_query`` plus paginated ``get_query_results``."""

        request = ingest_pb2.RunQueryRequest(
            query=sql,
            timeout_ms=_server_timeout(server_timeout_ms),
            dry_run=dry_run,
            page_size=page_size or 0,
        )
        page: Any
        page, envelope = self._ingest._run_query(
            request,
            timeout=timeout,
            cancellation_event=cancellation_event,
        )
        polls = 0
        while page.state == "RUNNING":
            polls += 1
            if polls > MAX_QUERY_POLLS:
                raise MedallionError(
                    f"Medallion query polling exceeded {MAX_QUERY_POLLS} attempts without completing.",
                    code="MEDALLION_QUERY_POLL_LIMIT",
                    request_id=envelope.request_id,
                )
            self._ingest._wait_before_poll(polls, envelope, cancellation_event)
            page, envelope = self._ingest._get_query_results(
                ingest_pb2.GetQueryResultsRequest(
                    name=page.name,
                    page_size=page_size or 0,
                ),
                timeout=timeout,
                cancellation_event=cancellation_event,
            )

        request_id = envelope.request_id
        _require_succeeded(page, request_id)
        query_name = page.name or None
        columns = [
            TableColumn(name=col.name, type=col.type, nullable=col.nullable)
            for col in page.schema.columns
        ]
        total_rows = page.total_rows

        rows: list[dict[str, Any]] = []
        seen_tokens: set[str] = set()
        pages = 0
        while True:
            pages += 1
            if pages > MAX_RESULT_PAGES:
                raise MedallionError(
                    f"Medallion iteration exceeded {MAX_RESULT_PAGES} pages.",
                    code="MEDALLION_PAGINATION_LIMIT",
                )
            for row in page.rows:
                rows.append(MessageToDict(row))
            token = page.next_page_token
            if not token:
                break
            if query_name is None:
                raise _invalid_ingest_response(
                    "Medallion returned a continuation token without a query resource name.",
                    request_id,
                )
            if token in seen_tokens:
                raise _repeated_token()
            seen_tokens.add(token)
            page, request_id = self._ingest.get_query_results(
                ingest_pb2.GetQueryResultsRequest(
                    name=query_name,
                    page_token=token,
                    page_size=page_size or 0,
                ),
                timeout=timeout,
                cancellation_event=cancellation_event,
            )
            _require_succeeded(page, request_id)

        return BigQueryQueryResult(
            rows=rows,
            columns=columns,
            total_rows=total_rows,
            query_name=query_name,
            dry_run=dry_run,
            request_id=request_id,
        )


class TrackCompatAdapter:
    """Thin Segment-style adapter translating ``track`` and ``identify`` into CloudEvents."""

    def __init__(
        self,
        publisher: CloudEventsPublisher,
        *,
        namespace: str = DEFAULT_TRACK_NAMESPACE,
        source: str = DEFAULT_TRACK_SOURCE,
        table_name: str | None = None,
    ) -> None:
        if not isinstance(publisher, CloudEventsPublisher):
            raise MedallionError(
                "TrackCompatAdapter requires a CloudEventsPublisher.",
                code="MEDALLION_INVALID_OPTIONS",
            )
        if (
            not isinstance(namespace, str)
            or _NAMESPACE_PATTERN.fullmatch(namespace) is None
        ):
            raise MedallionError(
                "TrackCompatAdapter namespace must be a lowercase reverse-DNS prefix.",
                code="MEDALLION_INVALID_OPTIONS",
            )
        self._publisher = publisher
        self._namespace = namespace
        self._source = source
        self._table_name = table_name

    def track(
        self,
        payload: Mapping[str, Any] | None = None,
        *,
        event: str | None = None,
        user_id: str | None = None,
        anonymous_id: str | None = None,
        properties: Mapping[str, Any] | None = None,
        message_id: str | None = None,
        timestamp: str | datetime | None = None,
        traceparent: str | None = None,
        extensions: Mapping[str, Any] | None = None,
        table_name: str | None = None,
        secret_hygiene: SecretHygieneMode | None = None,
        idempotency_key: str | None = None,
        skip_invalid_rows: bool = False,
        timeout: float | None = None,
        cancellation_event: Event | None = None,
    ) -> CloudEventsPublishResult:
        """Translate a Segment-style ``track`` event into a CloudEvent v1.0."""

        if payload is not None:
            _check_payload_scope_spoofing(payload, "track")
            event = payload.get("event", event)
            user_id = payload.get("user_id", payload.get("userId", user_id))
            anonymous_id = payload.get(
                "anonymous_id", payload.get("anonymousId", anonymous_id)
            )
            properties = payload.get("properties", properties)
            message_id = payload.get("message_id", payload.get("messageId", message_id))
            timestamp = payload.get("timestamp", timestamp)
            traceparent = payload.get("traceparent", traceparent)
            extensions = payload.get("extensions", extensions)

        normalized_event = normalize_track_event_name(event or "")
        subject = _resolve_subject(user_id, anonymous_id, "track")
        ce = CloudEvent(
            specversion=CLOUDEVENTS_SPEC_VERSION,
            id=message_id,
            source=self._source,
            type=f"{self._namespace}.track.{normalized_event}.v1",
            subject=subject,
            time=timestamp,
            traceparent=traceparent,
            data=properties if properties is not None else {},
            extensions=extensions,
        )
        return self._publisher.publish(
            [ce],
            table_name=table_name or self._table_name,
            secret_hygiene=secret_hygiene,
            idempotency_key=idempotency_key,
            skip_invalid_rows=skip_invalid_rows,
            timeout=timeout,
            cancellation_event=cancellation_event,
        )

    def identify(
        self,
        payload: Mapping[str, Any] | None = None,
        *,
        user_id: str | None = None,
        traits: Mapping[str, Any] | None = None,
        message_id: str | None = None,
        timestamp: str | datetime | None = None,
        traceparent: str | None = None,
        extensions: Mapping[str, Any] | None = None,
        table_name: str | None = None,
        secret_hygiene: SecretHygieneMode | None = None,
        idempotency_key: str | None = None,
        skip_invalid_rows: bool = False,
        timeout: float | None = None,
        cancellation_event: Event | None = None,
    ) -> CloudEventsPublishResult:
        """Translate a Segment-style ``identify`` event into a CloudEvent v1.0."""

        if payload is not None:
            _check_payload_scope_spoofing(payload, "identify")
            user_id = payload.get("user_id", payload.get("userId", user_id))
            traits = payload.get("traits", traits)
            message_id = payload.get("message_id", payload.get("messageId", message_id))
            timestamp = payload.get("timestamp", timestamp)
            traceparent = payload.get("traceparent", traceparent)
            extensions = payload.get("extensions", extensions)

        subject = _resolve_subject(user_id, None, "identify")
        ce = CloudEvent(
            specversion=CLOUDEVENTS_SPEC_VERSION,
            id=message_id,
            source=self._source,
            type=f"{self._namespace}.identify.v1",
            subject=subject,
            time=timestamp,
            traceparent=traceparent,
            data=traits if traits is not None else {},
            extensions=extensions,
        )
        return self._publisher.publish(
            [ce],
            table_name=table_name or self._table_name,
            secret_hygiene=secret_hygiene,
            idempotency_key=idempotency_key,
            skip_invalid_rows=skip_invalid_rows,
            timeout=timeout,
            cancellation_event=cancellation_event,
        )


def normalize_track_event_name(event: str) -> str:
    if not isinstance(event, str):
        raise MedallionError(
            "track.event must be a non-empty string.",
            code="MEDALLION_INVALID_CLOUDEVENT",
        )
    snake = _CAMEL_BOUNDARY.sub(r"\1_\2", event.strip()).lower()
    normalized = _NON_ALNUM_RUN.sub("_", snake).strip("_")
    if not normalized or len(normalized) > _MAX_NORMALIZED_EVENT_LENGTH:
        raise MedallionError(
            "track.event must normalize to a non-empty lowercase identifier.",
            code="MEDALLION_INVALID_CLOUDEVENT",
        )
    return normalized


def _check_payload_scope_spoofing(payload: Mapping[str, Any], method: str) -> None:
    if not isinstance(payload, Mapping):
        raise MedallionError(
            f"{method} payload must be a mapping.",
            code="MEDALLION_INVALID_CLOUDEVENT",
        )
    for key in payload:
        if isinstance(key, str):
            assert_no_scope_spoofing_attribute(key, f"{method}.{key}")


def _resolve_subject(user_id: object, anonymous_id: object, method: str) -> str:
    if isinstance(user_id, str) and user_id.strip():
        return user_id
    if isinstance(anonymous_id, str) and anonymous_id.strip():
        return anonymous_id
    raise MedallionError(
        f"{method} requires a non-empty user_id.",
        code="MEDALLION_INVALID_CLOUDEVENT",
    )


def _derive_insert_all_key(
    bare_table_id: str,
    canonical_rows: Sequence[str],
    insert_ids: Sequence[str | None] | None,
) -> str:
    if (
        insert_ids is not None
        and len(insert_ids) == len(canonical_rows)
        and all(isinstance(item, str) and bool(item) for item in insert_ids)
    ):
        return stable_idempotency_key(
            "bq-insertall",
            bare_table_id,
            *(item for item in insert_ids if item is not None),
        )
    digest = hashlib.sha256()
    digest.update(bare_table_id.encode("utf-8"))
    for index, row_json in enumerate(canonical_rows):
        digest.update(b"\x1e")
        if insert_ids is not None and insert_ids[index]:
            digest.update((insert_ids[index] or "").encode("utf-8"))
        digest.update(b"\x1f")
        digest.update(row_json.encode("utf-8"))
    return stable_idempotency_key("bq-insertall", bare_table_id, digest.hexdigest())
