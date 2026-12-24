import { describe, expect, it, vi } from "vitest";
import {
  BigQueryCompatAdapter,
  CloudEventsPublisher,
  DEFAULT_TRACK_SOURCE,
  MedallionClient,
  normalizeTrackEventName,
  TrackCompatAdapter,
} from "../src/index.js";

const INGEST_SERVICE = "medallion.ingest.v1.MedallionIngestService";
const WORKSPACE_ID = "ws_01jz9q5g6rsf7r5ar4rah1b2c3";
const QUERY_NAME = "queries/01jz9q5g6rsf7r5ar4rah1b2c3";
const RETIRED_SCOPE_SNAKE = ["ten", "ant", "id"].join("_");

function newClient(fetch: typeof globalThis.fetch) {
  return new MedallionClient({
    baseUrl: "https://api.example.com",
    apiKey: "scoped_example_key",
    workspaceId: WORKSPACE_ID,
    fetch,
    retry: { initialDelayMs: 0, maxDelayMs: 0 },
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

describe("BigQueryCompatAdapter", () => {
  it("maps insertAll to AppendRows with deterministic idempotency keys and insertErrors", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse(
          {
            acceptedRows: "1",
            rowErrors: [
              {
                index: "1",
                error: { code: 3, message: "amount must be numeric" },
              },
            ],
          },
          200,
          { "x-request-id": "req_bq_1" },
        ),
    );
    const adapter = new BigQueryCompatAdapter(newClient(fetch));

    const rows = [
      { order_id: "ord_1", amount: 10 },
      { order_id: "ord_2", amount: "bad" },
    ];
    const first = await adapter.insertAll("orders", rows, {
      insertIds: ["ins-1", "ins-2"],
      skipInvalidRows: true,
    });
    const replay = await adapter.insertAll("orders", rows, {
      insertIds: ["ins-1", "ins-2"],
      skipInvalidRows: true,
    });

    expect(first.acceptedRows).toBe(1);
    expect(first.requestId).toBe("req_bq_1");
    expect(first.idempotencyKey).toBe(replay.idempotencyKey);
    expect(first.insertErrors).toEqual([
      { index: 1, code: 3, message: "amount must be numeric" },
    ]);

    const [url, init] = fetch.mock.calls[0]!;
    expect(url).toBe(`https://api.example.com/${INGEST_SERVICE}/AppendRows`);
    const headers = init?.headers as Headers;
    expect(headers.get("idempotency-key")).toBe(first.idempotencyKey);
    const body = requestBody(init);
    expect(body.table).toBe("tables/orders");
    expect(body.requestId).toBe(first.idempotencyKey);
    expect(body.skipInvalidRows).toBe(true);
    expect(body.rows).toEqual([
      { insertId: "ins-1", json: { amount: 10, order_id: "ord_1" } },
      { insertId: "ins-2", json: { amount: "bad", order_id: "ord_2" } },
    ]);
  });

  it("derives deterministic idempotency keys even without insertIds", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse({ acceptedRows: "1" }),
    );
    const adapter = new BigQueryCompatAdapter(newClient(fetch));

    const a = await adapter.insertAll("orders", [{ b: 2, a: 1 }]);
    const b = await adapter.insertAll("orders", [{ a: 1, b: 2 }]);

    expect(a.idempotencyKey).toBe(b.idempotencyKey);

    const htmlRow = await adapter.insertAll("orders", [
      { expr: "a < b & c > d" },
    ]);
    expect(htmlRow.idempotencyKey).toBe(
      "bq-insertall:792d434c-f56f-55c1-bb6b-0ffddd45c7ee",
    );

    await expect(
      adapter.insertAll("orders", [{ a: 1 }], { insertIds: [] }),
    ).rejects.toMatchObject({ code: "MEDALLION_INVALID_ROW" });
  });

  it("delegates query to RunQuery with transparent polling and pagination via GetQueryResults", async () => {
    let call = 0;
    const fetch = vi.fn(
      async (input: RequestInfo | URL, init?: RequestInit) => {
        call += 1;
        if (call === 1) {
          expect(String(input)).toContain("/RunQuery");
          expect(requestBody(init)).toEqual({
            query: "SELECT id FROM orders ORDER BY id",
            timeoutMs: "5000",
            pageSize: 2,
          });
          return jsonResponse({ name: QUERY_NAME, state: "RUNNING" });
        }
        if (call === 2) {
          expect(String(input)).toContain("/GetQueryResults");
          return jsonResponse({
            name: QUERY_NAME,
            state: "SUCCEEDED",
            schema: { columns: [{ name: "id", type: "STRING" }] },
            rows: [{ id: "ord_1" }, { id: "ord_2" }],
            nextPageToken: "page_2",
            totalRows: "3",
          });
        }
        expect(String(input)).toContain("/GetQueryResults");
        expect(requestBody(init).pageToken).toBe("page_2");
        return jsonResponse(
          {
            name: QUERY_NAME,
            state: "SUCCEEDED",
            rows: [{ id: "ord_3" }],
            totalRows: "3",
          },
          200,
          { "x-request-id": "req_q_done" },
        );
      },
    );
    const adapter = new BigQueryCompatAdapter(newClient(fetch));

    const result = await adapter.query("SELECT id FROM orders ORDER BY id", {
      serverTimeoutMs: 5_000,
      pageSize: 2,
    });

    expect(call).toBe(3);
    expect(result.queryName).toBe(QUERY_NAME);
    expect(result.requestId).toBe("req_q_done");
    expect(result.totalRows).toBe(3);
    expect(result.columns).toEqual([
      { name: "id", type: "STRING", nullable: false },
    ]);
    expect(result.rows).toEqual([
      { id: "ord_1" },
      { id: "ord_2" },
      { id: "ord_3" },
    ]);
  });
});

describe("TrackCompatAdapter", () => {
  it("translates track and identify into CNCF CloudEvents v1.0 via CloudEventsPublisher", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse({ acceptedRows: "1" }),
    );
    const publisher = new CloudEventsPublisher(newClient(fetch), {
      now: () => new Date("2026-12-24T15:00:00.000Z"),
    });
    const tracker = new TrackCompatAdapter(publisher, {
      namespace: "com.acme.shop",
      source: "urn:acme:storefront",
    });

    const tracked = await tracker.track({
      event: "Order Completed",
      userId: "usr_42",
      messageId: "msg_track_1",
      timestamp: "2026-12-24T14:55:00Z",
      properties: { order_id: "ord_9", total: 99 },
    });
    const identified = await tracker.identify({
      userId: "usr_42",
      messageId: "msg_ident_1",
      traits: { plan: "pro", seats: 5 },
    });

    expect(tracked.acceptedRows).toBe(1);
    expect(tracked.eventIds).toEqual(["msg_track_1"]);
    expect(identified.acceptedRows).toBe(1);
    expect(identified.eventIds).toEqual(["msg_ident_1"]);

    const trackRow = (
      requestBody(fetch.mock.calls[0]?.[1]).rows as Array<{
        insertId: string;
        json: Record<string, unknown>;
      }>
    )[0]!;
    expect(trackRow).toEqual({
      insertId: "msg_track_1",
      json: {
        datacontenttype: "application/json",
        data_json: '{"order_id":"ord_9","total":99}',
        event_id: "msg_track_1",
        event_type: "com.acme.shop.track.order_completed.v1",
        occurred_at: "2026-12-24T14:55:00.000Z",
        source: "urn:acme:storefront",
        specversion: "1.0",
        subject: "usr_42",
        traceparent: null,
      },
    });

    const identifyRow = (
      requestBody(fetch.mock.calls[1]?.[1]).rows as Array<{
        insertId: string;
        json: Record<string, unknown>;
      }>
    )[0]!;
    expect(identifyRow.json.event_type).toBe("com.acme.shop.identify.v1");
    expect(identifyRow.json.subject).toBe("usr_42");
    expect(identifyRow.json.data_json).toBe('{"plan":"pro","seats":5}');
  });

  it("inherits zero-leakage secret hygiene and scope spoofing guardrails", async () => {
    const fetch = vi.fn();
    const publisher = new CloudEventsPublisher(newClient(fetch));
    const tracker = new TrackCompatAdapter(publisher, {
      namespace: "com.acme.shop",
    });

    await expect(
      tracker.track({
        event: "CheckoutStarted",
        userId: "usr_1",
        properties: { api_key: "placeholder-key" },
      }),
    ).rejects.toMatchObject({ code: "MEDALLION_SECRET_DETECTED" });

    await expect(
      tracker.identify({
        userId: "usr_1",
        traits: { token: ["Bearer ", "example-token-placeholder"].join("") },
      }),
    ).rejects.toMatchObject({ code: "MEDALLION_SECRET_DETECTED" });

    await expect(
      tracker.track({
        event: "CheckoutStarted",
        userId: "usr_1",
        [RETIRED_SCOPE_SNAKE]: WORKSPACE_ID,
      } as never),
    ).rejects.toMatchObject({ code: "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" });

    expect(fetch).not.toHaveBeenCalled();
    expect(normalizeTrackEventName("InvoicePaid v2!")).toBe("invoice_paid_v2");
    expect(DEFAULT_TRACK_SOURCE).toBe("urn:jimtech:medallion-sdk");
  });

  it("uses canonical urn:jimtech:medallion-sdk as default track source", async () => {
    const fetch = vi.fn(
      async (_input: RequestInfo | URL, _init?: RequestInit) =>
        jsonResponse({ acceptedRows: "1" }),
    );
    const publisher = new CloudEventsPublisher(newClient(fetch));
    const tracker = new TrackCompatAdapter(publisher);

    await tracker.identify({ userId: "usr_default", messageId: "msg_def_1" });

    const row = (
      requestBody(fetch.mock.calls[0]?.[1]).rows as Array<{
        json: Record<string, unknown>;
      }>
    )[0]!;
    expect(row.json.source).toBe("urn:jimtech:medallion-sdk");
  });
});
