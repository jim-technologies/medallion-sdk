import { describe, expect, it, vi } from "vitest";
import {
  CLOUDEVENTS_TABLE_COLUMNS,
  CloudEventsPublisher,
  DEFAULT_CLOUDEVENTS_TABLE,
  MAX_CLOUDEVENT_DATA_BYTES,
  MedallionClient,
  toCloudEventJson,
  validateCloudEvent,
} from "../src/index.js";

const INGEST_SERVICE = "medallion.ingest.v1.MedallionIngestService";
const WORKSPACE_ID = "ws_01jz9q5g6rsf7r5ar4rah1b2c3";
const VALID_TRACEPARENT =
  "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

const RETIRED_SCOPE_SNAKE = ["ten", "ant", "id"].join("_");
const RETIRED_SCOPE_CAMEL = ["ten", "ant", "Id"].join("");
const RETIRED_ORG_SNAKE = ["organi", "zation", "id"].join("_");

function newClient(fetch: typeof globalThis.fetch) {
  return new MedallionClient({
    baseUrl: "https://api.example.com",
    apiKey: "scoped_example_key",
    workspaceId: WORKSPACE_ID,
    fetch,
  });
}

function jsonResponse(
  body: unknown,
  status = 200,
  headers: Record<string, string> = {},
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...headers },
  });
}

function requestBody(init: RequestInit | undefined): Record<string, unknown> {
  return JSON.parse(String(init?.body)) as Record<string, unknown>;
}

describe("CloudEventsPublisher", () => {
  it("ensures the canonical CloudEvents v1.0 table schema via CreateTable", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse({
          table: {
            name: `tables/${DEFAULT_CLOUDEVENTS_TABLE}`,
            schema: { columns: CLOUDEVENTS_TABLE_COLUMNS },
            timeColumn: "occurred_at",
            sortColumns: ["event_type", "occurred_at"],
          },
        }),
    );
    const publisher = new CloudEventsPublisher(newClient(fetch));

    const table = await publisher.ensureCloudEventsTable();

    const [url, init] = fetch.mock.calls[0]!;
    expect(url).toBe(`https://api.example.com/${INGEST_SERVICE}/CreateTable`);
    const body = requestBody(init);
    expect(body.tableId).toBe("cloudevents_audit");
    const wireTable = body.table as Record<string, unknown>;
    expect(wireTable.timeColumn).toBe("occurred_at");
    expect(wireTable.sortColumns).toEqual(["event_type", "occurred_at"]);
    const columns = (
      wireTable.schema as { columns: Array<Record<string, unknown>> }
    ).columns;
    expect(columns.map((column) => column.name)).toEqual([
      "event_id",
      "specversion",
      "event_type",
      "source",
      "subject",
      "occurred_at",
      "datacontenttype",
      "traceparent",
      "data_json",
    ]);
    expect(table.tableId).toBe("cloudevents_audit");
  });

  it("falls back idempotently to GetTable when CreateTable reports already_exists", async () => {
    let calls = 0;
    const fetch = vi.fn(async (input: RequestInfo | URL) => {
      calls += 1;
      if (calls === 1) {
        expect(String(input)).toContain("/CreateTable");
        return jsonResponse({ code: "already_exists" }, 409);
      }
      expect(String(input)).toContain("/GetTable");
      return jsonResponse({
        table: {
          name: "tables/erp_events",
          schema: { columns: CLOUDEVENTS_TABLE_COLUMNS },
          timeColumn: "occurred_at",
        },
      });
    });
    const publisher = new CloudEventsPublisher(newClient(fetch));

    const table = await publisher.ensureCloudEventsTable("erp_events");

    expect(calls).toBe(2);
    expect(table.tableId).toBe("erp_events");
  });

  it("publishes valid CloudEvents v1.0 rows with deterministic retry idempotency keys", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse({ acceptedRows: "2" }, 200, {
          "request-id": "req_ce_1",
        }),
    );
    const fixedNow = () => new Date("2026-12-24T12:00:00.000Z");
    const publisher = new CloudEventsPublisher(newClient(fetch), {
      now: fixedNow,
    });

    const eventA = {
      id: "evt_001",
      source: "urn:acme:erp-odoo",
      type: "com.acme.odoo.invoice_paid.v1",
      subject: "invoices/inv_100",
      traceparent: VALID_TRACEPARENT,
      data: {
        invoice_id: "inv_100",
        amount_cents: 4200,
        note: "task-123 desk-lamp",
      },
    };
    const eventB = {
      id: "evt_002",
      source: "https://api.acme.com/billing",
      type: "io.jimtech.medallion.orders.created.v1",
      time: "2026-12-24T11:30:00Z",
      data: { order_id: "ord_200", status: "confirmed" },
    };

    const first = await publisher.publish([eventA, eventB]);
    const retryReordered = await publisher.publish([eventB, eventA]);

    expect(first.acceptedRows).toBe(2);
    expect(first.tableId).toBe("cloudevents_audit");
    expect(first.eventIds).toEqual(["evt_001", "evt_002"]);
    expect(first.requestId).toBe("req_ce_1");
    expect(first.idempotencyKey).toBe(retryReordered.idempotencyKey);

    const [url, init] = fetch.mock.calls[0]!;
    expect(url).toBe(`https://api.example.com/${INGEST_SERVICE}/AppendRows`);
    const headers = init?.headers as Headers;
    expect(headers.get("idempotency-key")).toBe(first.idempotencyKey);
    expect(headers.get("medallion-api-key")).toBe("scoped_example_key");
    expect(headers.get("x-medallion-api-key")).toBe("scoped_example_key");
    expect(headers.get("medallion-workspace-id")).toBe(WORKSPACE_ID);
    expect(headers.get("x-medallion-workspace-id")).toBe(WORKSPACE_ID);

    const body = requestBody(init);
    expect(body.table).toBe("tables/cloudevents_audit");
    expect(body.requestId).toBe(first.idempotencyKey);
    const rows = body.rows as Array<{
      insertId: string;
      json: Record<string, unknown>;
    }>;
    expect(rows).toHaveLength(2);
    expect(rows[0]).toEqual({
      insertId: "evt_001",
      json: {
        datacontenttype: "application/json",
        data_json:
          '{"amount_cents":4200,"invoice_id":"inv_100","note":"task-123 desk-lamp"}',
        event_id: "evt_001",
        event_type: "com.acme.odoo.invoice_paid.v1",
        occurred_at: "2026-12-24T12:00:00.000Z",
        source: "urn:acme:erp-odoo",
        specversion: "1.0",
        subject: "invoices/inv_100",
        traceparent: VALID_TRACEPARENT,
      },
    });
    expect(rows[1]?.json.subject).toBeNull();
    expect(rows[1]?.json.traceparent).toBeNull();
  });

  it("serializes strict CNCF CloudEvents v1.0 JSON for direct HTTP receivers", () => {
    const raw = toCloudEventJson(
      {
        id: "evt_http_1",
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        subject: "invoices/42",
        time: "2026-12-24T12:00:00Z",
        dataschema: "https://schemas.acme.com/invoice-paid/v1.json",
        traceparent: VALID_TRACEPARENT,
        extensions: { partitionkey: "shard-a", retrycount: 2 },
        data: { invoice_id: "42", paid: true },
      },
      { now: () => new Date("2026-12-24T12:00:00.000Z") },
    );

    const parsed = JSON.parse(raw) as Record<string, unknown>;
    expect(parsed).toEqual({
      specversion: "1.0",
      id: "evt_http_1",
      source: "urn:acme:erp-odoo",
      type: "com.acme.odoo.invoice_paid.v1",
      subject: "invoices/42",
      time: "2026-12-24T12:00:00.000Z",
      datacontenttype: "application/json",
      dataschema: "https://schemas.acme.com/invoice-paid/v1.json",
      traceparent: VALID_TRACEPARENT,
      partitionkey: "shard-a",
      retrycount: 2,
      data: { invoice_id: "42", paid: true },
    });
  });

  it("rejects caller-supplied scope spoofing in top-level and extension attributes even in redact mode", async () => {
    const fetch = vi.fn();
    const publisher = new CloudEventsPublisher(newClient(fetch), {
      secretHygiene: "redact",
    });

    const spoofKeys = [
      "workspace_id",
      "workspaceId",
      "medallionworkspaceid",
      RETIRED_SCOPE_SNAKE,
      RETIRED_SCOPE_CAMEL,
      RETIRED_ORG_SNAKE,
    ];

    for (const spoofKey of spoofKeys) {
      await expect(
        publisher.publish([
          {
            source: "urn:acme:erp-odoo",
            type: "com.acme.odoo.invoice_paid.v1",
            [spoofKey]: WORKSPACE_ID,
          } as never,
        ]),
      ).rejects.toMatchObject({ code: "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" });

      await expect(
        publisher.publish([
          {
            source: "urn:acme:erp-odoo",
            type: "com.acme.odoo.invoice_paid.v1",
            extensions: { [spoofKey]: WORKSPACE_ID },
          },
        ]),
      ).rejects.toMatchObject({ code: "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" });
    }

    expect(fetch).not.toHaveBeenCalled();
  });

  it("rejects sensitive keys and token prefixes in strict mode without network I/O", async () => {
    const fetch = vi.fn();
    const publisher = new CloudEventsPublisher(newClient(fetch));

    const fakePat = ["mdl", "_pat_", "example1234567890abcdef"].join("");
    const fakeSvc = ["mdl", "_svc_", "example1234567890abcdef"].join("");
    const fakeGit = ["mdl", "_git_", "example1234567890abcdef"].join("");
    const fakeOpenAi = ["sk", "-", "example1234567890abcdef"].join("");
    const fakeGh = ["ghp", "_", "example", "0".repeat(29)].join("");
    const fakeAws = ["AKIA", "EXAMPLE123456789"].join("");
    const fakePem = [
      "-----",
      "BEGIN ",
      "PRIVATE ",
      "KEY-----",
      "\nplaceholder",
    ].join("");
    const fakeBearer = ["Bearer ", "example-jwt-placeholder"].join("");

    for (const sensitiveKey of [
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
    ]) {
      await expect(
        publisher.publish([
          {
            source: "urn:acme:erp-odoo",
            type: "com.acme.odoo.invoice_paid.v1",
            data: { nested: { [sensitiveKey]: "example-placeholder" } },
          },
        ]),
      ).rejects.toMatchObject({ code: "MEDALLION_SECRET_DETECTED" });
    }

    for (const tokenValue of [
      fakePat,
      fakeSvc,
      fakeGit,
      fakeOpenAi,
      fakeGh,
      fakeAws,
      fakePem,
      fakeBearer,
    ]) {
      let thrown: unknown;
      try {
        await publisher.publish([
          {
            source: "urn:acme:erp-odoo",
            type: "com.acme.odoo.invoice_paid.v1",
            data: { items: [{ header: tokenValue }] },
          },
        ]);
      } catch (error) {
        thrown = error;
      }
      expect(thrown).toMatchObject({ code: "MEDALLION_SECRET_DETECTED" });
      expect(String(thrown)).not.toContain(tokenValue);
    }

    expect(fetch).not.toHaveBeenCalled();
  });

  it("redacts sensitive keys and token values when secretHygiene is set to redact", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse({ acceptedRows: "1" }),
    );
    const publisher = new CloudEventsPublisher(newClient(fetch), {
      secretHygiene: "redact",
    });

    const fakePat = ["mdl", "_pat_", "example1234567890abcdef"].join("");
    const fakeBearer = ["Bearer ", "example-token-placeholder"].join("");
    const inputData = {
      order_id: "ord_1",
      api_key: "placeholder-key",
      nested: {
        clientSecret: "placeholder-secret",
        note: fakePat,
        authHeader: fakeBearer,
        safe: "ok",
      },
    };

    const result = await publisher.publish([
      {
        id: "evt_redact_1",
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        data: inputData,
      },
    ]);

    expect(result.acceptedRows).toBe(1);
    expect(inputData.api_key).toBe("placeholder-key");
    const body = requestBody(fetch.mock.calls[0]?.[1]);
    const rows = body.rows as Array<{ json: { data_json: string } }>;
    const stored = JSON.parse(rows[0]!.json.data_json) as Record<
      string,
      unknown
    >;
    expect(stored).toEqual({
      api_key: "[REDACTED]",
      nested: {
        authHeader: "[REDACTED]",
        clientSecret: "[REDACTED]",
        note: "[REDACTED]",
        safe: "ok",
      },
      order_id: "ord_1",
    });
  });

  it("enforces data size <= 64 KiB, JSON depth <= 8, and strict CloudEvent field validation", () => {
    const validDepth8 = {
      a: { b: { c: { d: { e: { f: { g: { leaf: 1 } } } } } } },
    };
    expect(
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        data: validDepth8,
      }).id.length,
    ).toBeGreaterThan(0);

    const invalidDepth9 = {
      a: { b: { c: { d: { e: { f: { g: { h: { leaf: 1 } } } } } } } },
    };
    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        data: invalidDepth9,
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        data: { blob: "x".repeat(MAX_CLOUDEVENT_DATA_BYTES) },
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_CLOUDEVENT_TOO_LARGE" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "Invalid.Type",
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        specversion: "0.3",
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        traceparent: "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );
  });

  it("rejects data_base64, explicit null data, unknown unsafe top-level keys, and unparseable URIs", () => {
    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        data_base64: "AQID",
      } as never),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        data: null,
      } as never),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        bad_ext: "value",
      } as never),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        api_key: "placeholder-key",
      } as never),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_SECRET_DETECTED" }),
    );

    const withTopLevelExt = validateCloudEvent({
      source: "urn:acme:erp-odoo",
      type: "com.acme.odoo.invoice_paid.v1",
      partitionkey: "shard-b",
    } as never);
    expect(withTopLevelExt.extensions).toEqual({ partitionkey: "shard-b" });

    expect(() =>
      validateCloudEvent({
        source: "https://[::1:bad",
        type: "com.acme.odoo.invoice_paid.v1",
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        source: "urn:acme:erp-odoo",
        type: "com.acme.odoo.invoice_paid.v1",
        dataschema: "https://[::1:bad",
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_INVALID_CLOUDEVENT" }),
    );

    expect(() =>
      validateCloudEvent({
        source: ["https://user", ":", "placeholder@api.acme.com"].join(""),
        type: "com.acme.odoo.invoice_paid.v1",
      }),
    ).toThrowError(
      expect.objectContaining({ code: "MEDALLION_SECRET_DETECTED" }),
    );
  });
});
