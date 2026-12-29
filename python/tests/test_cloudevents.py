from __future__ import annotations

import json
import threading
import unittest
from collections.abc import Callable
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from medallion import (
    CLOUDEVENTS_TABLE_COLUMNS,
    DEFAULT_CLOUDEVENTS_TABLE,
    MAX_CLOUDEVENT_DATA_BYTES,
    CloudEvent,
    CloudEventsPublisher,
    MedallionClient,
    MedallionError,
    to_cloudevent_json,
    validate_cloudevent,
)

WORKSPACE_ID = "ws_01jz9q5g6rsf7r5ar4rah1b2c3"
INGEST_SERVICE = "/medallion.ingest.v1.MedallionIngestService"
VALID_TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

RETIRED_SCOPE_SNAKE = "_".join(("ten", "ant", "id"))
RETIRED_SCOPE_CAMEL = "".join(("ten", "ant", "Id"))
RETIRED_ORG_SNAKE = "_".join(("organi", "zation", "id"))

StatusResponder = Callable[[str, dict[str, Any]], tuple[int, dict[str, Any]]]


class MockIngestServer:
    def __init__(self, responder: StatusResponder) -> None:
        self.responder = responder
        self.requests: list[dict[str, Any]] = []

    def __enter__(self) -> MockIngestServer:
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
                status, payload = outer.responder(self.path, body)
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("x-request-id", "req_py_ce")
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


def _client(server: MockIngestServer) -> MedallionClient:
    return MedallionClient(
        base_url=server.url,
        api_key="scoped-example-key",
        workspace_id=WORKSPACE_ID,
    )


class CloudEventsPublisherTests(unittest.TestCase):
    def test_ensure_cloudevents_table_creates_canonical_schema(self) -> None:
        def responder(_path: str, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            return 200, {
                "table": {
                    "name": f"tables/{DEFAULT_CLOUDEVENTS_TABLE}",
                    "schema": {
                        "columns": [
                            {
                                "name": col.name,
                                "type": col.type,
                                "nullable": col.nullable,
                            }
                            for col in CLOUDEVENTS_TABLE_COLUMNS
                        ]
                    },
                    "timeColumn": "occurred_at",
                    "sortColumns": ["event_type", "occurred_at"],
                }
            }

        with MockIngestServer(responder) as server:
            publisher = CloudEventsPublisher(_client(server))
            table = publisher.ensure_cloudevents_table()

            req = server.requests[0]
            self.assertEqual(req["path"], f"{INGEST_SERVICE}/CreateTable")
            self.assertEqual(req["body"]["tableId"], "cloudevents_audit")
            columns = req["body"]["table"]["schema"]["columns"]
            self.assertEqual(
                [col["name"] for col in columns],
                [
                    "event_id",
                    "specversion",
                    "event_type",
                    "source",
                    "subject",
                    "occurred_at",
                    "datacontenttype",
                    "traceparent",
                    "data_json",
                ],
            )
            self.assertEqual(req["body"]["table"]["timeColumn"], "occurred_at")
            self.assertEqual(
                req["body"]["table"]["sortColumns"], ["event_type", "occurred_at"]
            )
            self.assertEqual(table.table_id, "cloudevents_audit")

    def test_ensure_cloudevents_table_falls_back_on_already_exists(self) -> None:
        calls = {"count": 0}

        def responder(path: str, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            calls["count"] += 1
            if calls["count"] == 1:
                self.assertEqual(path, f"{INGEST_SERVICE}/CreateTable")
                return 409, {"code": "already_exists"}
            self.assertEqual(path, f"{INGEST_SERVICE}/GetTable")
            return 200, {"table": {"name": "tables/erp_events"}}

        with MockIngestServer(responder) as server:
            publisher = CloudEventsPublisher(_client(server))
            table = publisher.ensure_cloudevents_table("erp_events")
            self.assertEqual(calls["count"], 2)
            self.assertEqual(table.table_id, "erp_events")

    def test_publish_deterministic_idempotency_and_canonical_row_shape(self) -> None:
        def responder(_path: str, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            return 200, {"acceptedRows": "2"}

        fixed_now = lambda: datetime(2026, 12, 24, 12, 0, 0, tzinfo=UTC)  # noqa: E731
        event_a = CloudEvent(
            id="evt_001",
            source="urn:acme:erp-odoo",
            type="com.acme.odoo.invoice_paid.v1",
            subject="invoices/inv_100",
            traceparent=VALID_TRACEPARENT,
            data={"invoice_id": "inv_100", "amount_cents": 4200, "note": "task-123"},
        )
        event_b = {
            "id": "evt_002",
            "source": "https://api.acme.com/billing",
            "type": "io.jimtech.medallion.orders.created.v1",
            "time": "2026-12-24T11:30:00Z",
            "data": {"order_id": "ord_200"},
        }

        with MockIngestServer(responder) as server:
            publisher = CloudEventsPublisher(_client(server), now=fixed_now)
            first = publisher.publish([event_a, event_b])
            retry = publisher.publish([event_b, event_a])

            self.assertEqual(first.accepted_rows, 2)
            self.assertEqual(first.table_id, "cloudevents_audit")
            self.assertEqual(first.event_ids, ["evt_001", "evt_002"])
            self.assertEqual(first.idempotency_key, retry.idempotency_key)

            req = server.requests[0]
            self.assertEqual(req["path"], f"{INGEST_SERVICE}/AppendRows")
            self.assertEqual(req["headers"]["Idempotency-Key"], first.idempotency_key)
            self.assertEqual(req["body"]["requestId"], first.idempotency_key)
            row0 = req["body"]["rows"][0]
            self.assertEqual(row0["insertId"], "evt_001")
            self.assertEqual(
                row0["json"],
                {
                    "event_id": "evt_001",
                    "specversion": "1.0",
                    "event_type": "com.acme.odoo.invoice_paid.v1",
                    "source": "urn:acme:erp-odoo",
                    "subject": "invoices/inv_100",
                    "occurred_at": "2026-12-24T12:00:00Z",
                    "datacontenttype": "application/json",
                    "traceparent": VALID_TRACEPARENT,
                    "data_json": '{"amount_cents":4200,"invoice_id":"inv_100","note":"task-123"}',
                },
            )

    def test_to_cloudevent_json_serializes_strict_envelope(self) -> None:
        raw = to_cloudevent_json(
            CloudEvent(
                id="evt_http_1",
                source="urn:acme:erp-odoo",
                type="com.acme.odoo.invoice_paid.v1",
                subject="invoices/42",
                time="2026-12-24T12:00:00Z",
                dataschema="https://schemas.acme.com/invoice-paid/v1.json",
                traceparent=VALID_TRACEPARENT,
                extensions={"partitionkey": "shard-a", "retrycount": 2},
                data={"invoice_id": "42", "paid": True},
            )
        )
        parsed = json.loads(raw)
        self.assertEqual(
            parsed,
            {
                "specversion": "1.0",
                "id": "evt_http_1",
                "source": "urn:acme:erp-odoo",
                "type": "com.acme.odoo.invoice_paid.v1",
                "subject": "invoices/42",
                "time": "2026-12-24T12:00:00Z",
                "datacontenttype": "application/json",
                "dataschema": "https://schemas.acme.com/invoice-paid/v1.json",
                "traceparent": VALID_TRACEPARENT,
                "partitionkey": "shard-a",
                "retrycount": 2,
                "data": {"invoice_id": "42", "paid": True},
            },
        )

    def test_rejects_scope_spoofing_in_top_level_and_extensions_even_in_redact_mode(
        self,
    ) -> None:
        def fail_if_called(
            _path: str, _body: dict[str, Any]
        ) -> tuple[int, dict[str, Any]]:
            raise AssertionError("network must not be called")

        spoof_keys = (
            "workspace_id",
            "workspaceId",
            "medallionworkspaceid",
            RETIRED_SCOPE_SNAKE,
            RETIRED_SCOPE_CAMEL,
            RETIRED_ORG_SNAKE,
        )
        with MockIngestServer(fail_if_called) as server:
            publisher = CloudEventsPublisher(_client(server), secret_hygiene="redact")
            for key in spoof_keys:
                with self.assertRaises(MedallionError) as ctx_top:
                    publisher.publish(
                        [
                            {
                                "source": "urn:acme:erp-odoo",
                                "type": "com.acme.odoo.invoice_paid.v1",
                                key: WORKSPACE_ID,
                            }
                        ]
                    )
                self.assertEqual(
                    ctx_top.exception.code, "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING"
                )

                with self.assertRaises(MedallionError) as ctx_ext:
                    publisher.publish(
                        [
                            CloudEvent(
                                source="urn:acme:erp-odoo",
                                type="com.acme.odoo.invoice_paid.v1",
                                extensions={key: WORKSPACE_ID},
                            )
                        ]
                    )
                self.assertEqual(
                    ctx_ext.exception.code, "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING"
                )
            self.assertEqual(server.requests, [])

    def test_secret_hygiene_reject_and_redact(self) -> None:
        def accept(_path: str, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
            return 200, {"acceptedRows": "1"}

        fake_pat = "".join(("mdl", "_pat_", "example1234567890abcdef"))
        fake_svc = "".join(("mdl", "_svc_", "example1234567890abcdef"))
        fake_git = "".join(("mdl", "_git_", "example1234567890abcdef"))
        fake_sk = "".join(("sk", "-", "example1234567890abcdef"))
        fake_ghp = "".join(("ghp", "_", "example", "0" * 29))
        fake_aws = "".join(("AKIA", "EXAMPLE123456789"))
        fake_pem = "".join(("-----", "BEGIN ", "PRIVATE ", "KEY-----", "\nplaceholder"))
        fake_bearer = "".join(("Bearer ", "example-token-placeholder"))

        with MockIngestServer(accept) as server:
            strict = CloudEventsPublisher(_client(server))
            for key in (
                "password",
                "secret",
                "api_key",
                "apiKey",
                "access_token",
                "refresh_token",
                "private_key",
                "authorization",
                "cookie",
                "client_secret",
            ):
                with self.assertRaises(MedallionError) as ctx:
                    strict.publish(
                        [
                            CloudEvent(
                                source="urn:acme:erp-odoo",
                                type="com.acme.odoo.invoice_paid.v1",
                                data={"nested": {key: "placeholder-secret"}},
                            )
                        ]
                    )
                self.assertEqual(ctx.exception.code, "MEDALLION_SECRET_DETECTED")

            for token in (
                fake_pat,
                fake_svc,
                fake_git,
                fake_sk,
                fake_ghp,
                fake_aws,
                fake_pem,
                fake_bearer,
            ):
                with self.assertRaises(MedallionError) as ctx:
                    strict.publish(
                        [
                            CloudEvent(
                                source="urn:acme:erp-odoo",
                                type="com.acme.odoo.invoice_paid.v1",
                                data={"items": [{"header": token}]},
                            )
                        ]
                    )
                self.assertEqual(ctx.exception.code, "MEDALLION_SECRET_DETECTED")
                self.assertNotIn(token, str(ctx.exception))

            self.assertEqual(server.requests, [])

            redacting = CloudEventsPublisher(_client(server), secret_hygiene="redact")
            original = {
                "order_id": "ord_1",
                "api_key": "placeholder-key",
                "nested": {
                    "clientSecret": "placeholder-secret",
                    "note": fake_pat,
                    "authHeader": fake_bearer,
                    "safe": "ok",
                },
            }
            res = redacting.publish(
                [
                    CloudEvent(
                        id="evt_redact_1",
                        source="urn:acme:erp-odoo",
                        type="com.acme.odoo.invoice_paid.v1",
                        data=original,
                    )
                ]
            )
            self.assertEqual(res.accepted_rows, 1)
            self.assertEqual(original["api_key"], "placeholder-key")
            stored = json.loads(
                server.requests[0]["body"]["rows"][0]["json"]["data_json"]
            )
            self.assertEqual(
                stored,
                {
                    "order_id": "ord_1",
                    "api_key": "[REDACTED]",
                    "nested": {
                        "clientSecret": "[REDACTED]",
                        "note": "[REDACTED]",
                        "authHeader": "[REDACTED]",
                        "safe": "ok",
                    },
                },
            )

    def test_size_and_depth_bounds(self) -> None:
        depth8 = {"a": {"b": {"c": {"d": {"e": {"f": {"g": {"leaf": 1}}}}}}}}
        validated = validate_cloudevent(
            CloudEvent(
                source="urn:acme:erp-odoo",
                type="com.acme.odoo.invoice_paid.v1",
                data=depth8,
            )
        )
        self.assertTrue(bool(validated.id))

        with self.assertRaises(MedallionError) as ctx_depth:
            validate_cloudevent(
                CloudEvent(
                    source="urn:acme:erp-odoo",
                    type="com.acme.odoo.invoice_paid.v1",
                    data={"root": depth8},
                )
            )
        self.assertEqual(
            ctx_depth.exception.code, "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED"
        )

        with self.assertRaises(MedallionError) as ctx_size:
            validate_cloudevent(
                CloudEvent(
                    source="urn:acme:erp-odoo",
                    type="com.acme.odoo.invoice_paid.v1",
                    data={"blob": "x" * MAX_CLOUDEVENT_DATA_BYTES},
                )
            )
        self.assertEqual(ctx_size.exception.code, "MEDALLION_CLOUDEVENT_TOO_LARGE")

    def test_rejects_explicit_null_data_on_mapping_but_allows_omitted_data(
        self,
    ) -> None:
        # Omitted data on constructed CloudEvent and mapping stays valid.
        constructed = validate_cloudevent(
            CloudEvent(
                source="urn:acme:erp-odoo",
                type="com.acme.odoo.invoice_paid.v1",
            )
        )
        self.assertEqual(constructed.data, {})
        omitted = validate_cloudevent(
            {
                "source": "urn:acme:erp-odoo",
                "type": "com.acme.odoo.invoice_paid.v1",
            }
        )
        self.assertEqual(omitted.data, {})

        # Explicit "data": null in parsed JSON mapping must be rejected.
        parsed_null = json.loads(
            '{"specversion":"1.0","source":"urn:acme:erp-odoo",'
            '"type":"com.acme.odoo.invoice_paid.v1","data":null}'
        )
        with self.assertRaises(MedallionError) as ctx_null:
            validate_cloudevent(parsed_null)
        self.assertEqual(ctx_null.exception.code, "MEDALLION_INVALID_CLOUDEVENT")

        # Top-level secret keys and invalid URIs fail closed.
        with self.assertRaises(MedallionError) as ctx_secret:
            validate_cloudevent(
                {
                    "source": "urn:acme:erp-odoo",
                    "type": "com.acme.odoo.invoice_paid.v1",
                    "api_key": "placeholder-key",
                }
            )
        self.assertEqual(ctx_secret.exception.code, "MEDALLION_SECRET_DETECTED")

        with self.assertRaises(MedallionError) as ctx_uri:
            validate_cloudevent(
                CloudEvent(
                    source="https://api.acme.com:99999",
                    type="com.acme.odoo.invoice_paid.v1",
                )
            )
        self.assertEqual(ctx_uri.exception.code, "MEDALLION_INVALID_CLOUDEVENT")


if __name__ == "__main__":
    unittest.main()
