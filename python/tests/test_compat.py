from __future__ import annotations

import json
import threading
import unittest
from collections.abc import Callable
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from medallion import (
    DEFAULT_TRACK_SOURCE,
    BigQueryCompatAdapter,
    CloudEventsPublisher,
    MedallionClient,
    MedallionError,
    RetryConfig,
    TableColumn,
    TrackCompatAdapter,
    normalize_track_event_name,
)

WORKSPACE_ID = "ws_01jz9q5g6rsf7r5ar4rah1b2c3"
INGEST_SERVICE = "/medallion.ingest.v1.MedallionIngestService"
QUERY_NAME = "queries/01jz9q5g6rsf7r5ar4rah1b2c3"
RETIRED_SCOPE_SNAKE = "_".join(("ten", "ant", "id"))

Responder = Callable[[str, dict[str, Any]], dict[str, Any]]


class MockCompatServer:
    def __init__(self, responder: Responder) -> None:
        self.responder = responder
        self.requests: list[dict[str, Any]] = []

    def __enter__(self) -> MockCompatServer:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("content-length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                outer.requests.append(
                    {
                        "path": self.path,
                        "headers": dict(self.headers.items()),
                        "body": body,
                    }
                )
                payload = outer.responder(self.path, body)
                self.send_response(200)
                self.send_header("content-type", "application/json")
                self.send_header("x-request-id", "req_py_compat")
                self.end_headers()
                self.wfile.write(json.dumps(payload).encode("utf-8"))

            def log_message(self, _format: str, *args: Any) -> None:
                return

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.server.shutdown()
        self.thread.join(timeout=2)
        self.server.server_close()

    @property
    def url(self) -> str:
        host, port = self.server.server_address
        return f"http://{host}:{port}"


def _client(server: MockCompatServer) -> MedallionClient:
    return MedallionClient(
        base_url=server.url,
        api_key="scoped-example-key",
        workspace_id=WORKSPACE_ID,
        retry=RetryConfig(initial_backoff=0.0, max_backoff=0.0),
    )


class BigQueryCompatAdapterTests(unittest.TestCase):
    def test_insert_all_delegates_to_append_rows_with_deterministic_key(self) -> None:
        def responder(_path: str, _body: dict[str, Any]) -> dict[str, Any]:
            return {
                "acceptedRows": "1",
                "rowErrors": [
                    {
                        "index": "1",
                        "error": {"code": 3, "message": "amount must be numeric"},
                    }
                ],
            }

        with MockCompatServer(responder) as server:
            adapter = BigQueryCompatAdapter(_client(server))
            rows = [
                {"order_id": "ord_1", "amount": 10},
                {"order_id": "ord_2", "amount": "bad"},
            ]
            first = adapter.insert_all(
                "orders",
                rows,
                insert_ids=["ins-1", "ins-2"],
                skip_invalid_rows=True,
            )
            replay = adapter.insert_all(
                "orders",
                rows,
                insert_ids=["ins-1", "ins-2"],
                skip_invalid_rows=True,
            )

            self.assertEqual(first.accepted_rows, 1)
            self.assertEqual(first.idempotency_key, replay.idempotency_key)
            self.assertEqual(len(first.insert_errors), 1)
            self.assertEqual(first.insert_errors[0].index, 1)
            req = server.requests[0]
            self.assertEqual(req["path"], f"{INGEST_SERVICE}/AppendRows")
            self.assertEqual(req["headers"]["Idempotency-Key"], first.idempotency_key)
            self.assertEqual(req["body"]["table"], "tables/orders")
            self.assertEqual(req["body"]["skipInvalidRows"], True)

    def test_insert_all_deterministic_key_without_insert_ids(self) -> None:
        with MockCompatServer(lambda _p, _b: {"acceptedRows": "1"}) as server:
            adapter = BigQueryCompatAdapter(_client(server))
            a = adapter.insert_all("orders", [{"b": 2, "a": 1}])
            b = adapter.insert_all("orders", [{"a": 1, "b": 2}])
            self.assertEqual(a.idempotency_key, b.idempotency_key)

            html_row = adapter.insert_all("orders", [{"expr": "a < b & c > d"}])
            self.assertEqual(
                html_row.idempotency_key,
                "bq-insertall:792d434c-f56f-55c1-bb6b-0ffddd45c7ee",
            )

            with self.assertRaises(MedallionError) as ctx_empty:
                adapter.insert_all("orders", [{"a": 1}], insert_ids=[])
            self.assertEqual(ctx_empty.exception.code, "MEDALLION_INVALID_ROW")

    def test_query_polls_and_paginates_get_query_results(self) -> None:
        calls = {"count": 0}

        def responder(path: str, body: dict[str, Any]) -> dict[str, Any]:
            calls["count"] += 1
            if calls["count"] == 1:
                self.assertEqual(path, f"{INGEST_SERVICE}/RunQuery")
                self.assertEqual(body["query"], "SELECT id FROM orders ORDER BY id")
                return {"name": QUERY_NAME, "state": "RUNNING"}
            if calls["count"] == 2:
                self.assertEqual(path, f"{INGEST_SERVICE}/GetQueryResults")
                return {
                    "name": QUERY_NAME,
                    "state": "SUCCEEDED",
                    "schema": {"columns": [{"name": "id", "type": "STRING"}]},
                    "rows": [{"id": "ord_1"}, {"id": "ord_2"}],
                    "nextPageToken": "page_2",
                    "totalRows": "3",
                }
            self.assertEqual(body["pageToken"], "page_2")
            return {
                "name": QUERY_NAME,
                "state": "SUCCEEDED",
                "rows": [{"id": "ord_3"}],
                "totalRows": "3",
            }

        with MockCompatServer(responder) as server:
            adapter = BigQueryCompatAdapter(_client(server))
            result = adapter.query(
                "SELECT id FROM orders ORDER BY id",
                server_timeout_ms=5_000,
                page_size=2,
            )
            self.assertEqual(calls["count"], 3)
            self.assertEqual(result.query_name, QUERY_NAME)
            self.assertEqual(result.total_rows, 3)
            self.assertEqual(
                result.columns,
                [TableColumn(name="id", type="STRING", nullable=False)],
            )
            self.assertEqual(
                result.rows,
                [{"id": "ord_1"}, {"id": "ord_2"}, {"id": "ord_3"}],
            )


class TrackCompatAdapterTests(unittest.TestCase):
    def test_track_and_identify_delegate_to_cloudevents_publisher(self) -> None:
        fixed_now = lambda: datetime(2026, 12, 24, 15, 0, 0, tzinfo=UTC)  # noqa: E731
        with MockCompatServer(lambda _p, _b: {"acceptedRows": "1"}) as server:
            publisher = CloudEventsPublisher(_client(server), now=fixed_now)
            tracker = TrackCompatAdapter(
                publisher,
                namespace="com.acme.shop",
                source="urn:acme:storefront",
            )

            tracked = tracker.track(
                event="Order Completed",
                user_id="usr_42",
                message_id="msg_track_1",
                timestamp="2026-12-24T14:55:00Z",
                properties={"order_id": "ord_9", "total": 99},
            )
            identified = tracker.identify(
                user_id="usr_42",
                message_id="msg_ident_1",
                traits={"plan": "pro", "seats": 5},
            )

            self.assertEqual(tracked.accepted_rows, 1)
            self.assertEqual(identified.accepted_rows, 1)

            track_row = server.requests[0]["body"]["rows"][0]
            self.assertEqual(track_row["insertId"], "msg_track_1")
            self.assertEqual(
                track_row["json"]["event_type"],
                "com.acme.shop.track.order_completed.v1",
            )
            self.assertEqual(track_row["json"]["subject"], "usr_42")
            self.assertEqual(
                track_row["json"]["data_json"], '{"order_id":"ord_9","total":99}'
            )

            identify_row = server.requests[1]["body"]["rows"][0]
            self.assertEqual(
                identify_row["json"]["event_type"], "com.acme.shop.identify.v1"
            )
            self.assertEqual(identify_row["json"]["subject"], "usr_42")
            self.assertEqual(
                identify_row["json"]["data_json"], '{"plan":"pro","seats":5}'
            )

    def test_inherits_secret_hygiene_and_scope_spoofing_guardrails(self) -> None:
        def fail_if_called(_p: str, _b: dict[str, Any]) -> dict[str, Any]:
            raise AssertionError("network must not be called")

        with MockCompatServer(fail_if_called) as server:
            publisher = CloudEventsPublisher(_client(server))
            tracker = TrackCompatAdapter(publisher, namespace="com.acme.shop")

            with self.assertRaises(MedallionError) as ctx_secret:
                tracker.track(
                    event="CheckoutStarted",
                    user_id="usr_1",
                    properties={"api_key": "placeholder-key"},
                )
            self.assertEqual(ctx_secret.exception.code, "MEDALLION_SECRET_DETECTED")

            with self.assertRaises(MedallionError) as ctx_bearer:
                tracker.identify(
                    user_id="usr_1",
                    traits={"token": "".join(("Bearer ", "example-token-placeholder"))},
                )
            self.assertEqual(ctx_bearer.exception.code, "MEDALLION_SECRET_DETECTED")

            with self.assertRaises(MedallionError) as ctx_spoof:
                tracker.track(
                    {
                        "event": "CheckoutStarted",
                        "userId": "usr_1",
                        RETIRED_SCOPE_SNAKE: WORKSPACE_ID,
                    }
                )
            self.assertEqual(
                ctx_spoof.exception.code, "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING"
            )
            self.assertEqual(server.requests, [])
            self.assertEqual(
                normalize_track_event_name("InvoicePaid v2!"), "invoice_paid_v2"
            )
            self.assertEqual(DEFAULT_TRACK_SOURCE, "urn:jimtech:medallion-sdk")

    def test_uses_canonical_default_track_source(self) -> None:
        with MockCompatServer(lambda _p, _b: {"acceptedRows": "1"}) as server:
            publisher = CloudEventsPublisher(_client(server))
            tracker = TrackCompatAdapter(publisher)
            tracker.identify(user_id="usr_default", message_id="msg_def_1")
            row = server.requests[0]["body"]["rows"][0]["json"]
            self.assertEqual(row["source"], "urn:jimtech:medallion-sdk")


if __name__ == "__main__":
    unittest.main()
