import { createHash } from "node:crypto";

import type { MedallionClient } from "./client.js";
import {
  assertNoScopeSpoofingAttribute,
  type CloudEventExtensionValue,
  type CloudEventsPublisher,
  type CloudEventsPublishOptions,
  type CloudEventsPublishResult,
} from "./cloudevents.js";
import { MedallionError } from "./errors.js";
import {
  ingestIdempotencyKey,
  invalidIngestResponse,
  MAX_INGEST_BATCH_ROWS,
  nonNegativeCount,
  type ProtocolIngestClient,
  tableResourceName,
} from "./ingest.js";
import {
  assertIteratorPageWithinLimit,
  idempotencyKeyFromParts,
  repeatedCursor,
} from "./ingestion.js";
import { jsonString } from "./payload.js";
import { MAX_QUERY_POLLS } from "./tables.js";
import type {
  IngestQueryResponse,
  IngestRow,
  IngestWriteOptions,
  RequestOptions,
  ResponseMetadata,
  TableColumn,
  TableRow,
  TableRowError,
} from "./types.js";

export const DEFAULT_TRACK_NAMESPACE = "io.jimtech.medallion";
export const DEFAULT_TRACK_SOURCE = "urn:jimtech:medallion-sdk";

const NAMESPACE_PATTERN = /^[a-z0-9][a-z0-9-]*(?:\.[a-z0-9][a-z0-9-]*)*$/;
const MAX_NORMALIZED_EVENT_LENGTH = 128;

export interface BigQueryInsertAllOptions extends IngestWriteOptions {
  /** Optional per-row identifiers aligned one-to-one with `rows`. */
  insertIds?: readonly (string | undefined)[];
  skipInvalidRows?: boolean;
}

export interface BigQueryInsertAllResult extends ResponseMetadata {
  idempotencyKey: string;
  acceptedRows: number;
  insertErrors: TableRowError[];
}

export interface BigQueryQueryOptions extends RequestOptions {
  /** Synchronous server-side wait budget in milliseconds (`RunQuery.timeout_ms`). */
  serverTimeoutMs?: number;
  dryRun?: boolean;
  /** Maximum rows per page (`RunQuery.page_size` / `GetQueryResults.page_size`). */
  pageSize?: number;
}

export interface BigQueryQueryResult extends ResponseMetadata {
  queryName?: string;
  columns: TableColumn[];
  rows: Record<string, unknown>[];
  totalRows: number;
  dryRun: boolean;
}

/**
 * Thin BigQuery-style edge adapter translating `insertAll` and `query` calls
 * directly to canonical `medallion.ingest.v1` RPCs (`AppendRows`, `RunQuery`,
 * and paginated `GetQueryResults`).
 */
export class BigQueryCompatAdapter {
  readonly #ingest: ProtocolIngestClient;

  constructor(target: ProtocolIngestClient | MedallionClient) {
    this.#ingest = "ingest" in target ? target.ingest : target;
  }

  /**
   * BigQuery `tabledata.insertAll` analog delegating to `ingest.appendRows`
   * with a deterministic batch idempotency key.
   */
  async insertAll(
    tableId: string,
    rows: readonly TableRow[],
    options: BigQueryInsertAllOptions = {},
  ): Promise<BigQueryInsertAllResult> {
    if (!Array.isArray(rows) || rows.length === 0) {
      throw new MedallionError(
        "insertAll requires at least one JSON row object.",
        { code: "MEDALLION_INVALID_BATCH_SIZE" },
      );
    }
    if (rows.length > MAX_INGEST_BATCH_ROWS) {
      throw new MedallionError(
        `insertAll accepts at most ${MAX_INGEST_BATCH_ROWS} rows per batch.`,
        { code: "MEDALLION_INVALID_BATCH_SIZE" },
      );
    }
    if (
      options.insertIds !== undefined &&
      options.insertIds.length !== rows.length
    ) {
      throw new MedallionError(
        "insertAll insertIds must align one-to-one with rows.",
        { code: "MEDALLION_INVALID_ROW" },
      );
    }

    const table = tableResourceName(tableId, "compat.insertAll.tableId");
    const bare = table.slice("tables/".length);
    const canonicalRows: string[] = [];
    const wireRows: IngestRow[] = rows.map((row, index) => {
      if (row === null || typeof row !== "object" || Array.isArray(row)) {
        throw new MedallionError(
          `compat.insertAll.rows[${index}] must be a plain JSON object.`,
          { code: "MEDALLION_INVALID_ROW" },
        );
      }
      const canonical = jsonString(row, `compat.insertAll.rows[${index}]`);
      canonicalRows.push(canonical);
      const wire: IngestRow = {
        json: JSON.parse(canonical) as Record<string, unknown>,
      };
      const insertId = options.insertIds?.[index];
      if (insertId !== undefined) wire.insert_id = insertId;
      return wire;
    });

    const idempotencyKey =
      options.idempotencyKey !== undefined
        ? ingestIdempotencyKey(options.idempotencyKey)
        : deriveInsertAllIdempotencyKey(bare, canonicalRows, options.insertIds);

    const response = await this.#ingest.appendRows(
      {
        table,
        rows: wireRows,
        skip_invalid_rows: options.skipInvalidRows === true ? true : undefined,
      },
      {
        idempotencyKey,
        signal: options.signal,
        timeoutMs: options.timeoutMs,
      },
    );

    return {
      requestId: response.requestId,
      idempotencyKey,
      acceptedRows: nonNegativeCount(
        response.body.accepted_rows,
        "insertAll.acceptedRows",
        response.requestId,
      ),
      insertErrors: (response.body.row_errors ?? []).map((error) => ({
        index: nonNegativeCount(
          error.index,
          "insertAll.insertErrors",
          response.requestId,
        ),
        code: error.error?.code || undefined,
        message: error.error?.message || undefined,
      })),
    };
  }

  /**
   * BigQuery `jobs.query` analog delegating to `ingest.runQuery` and
   * transparently polling and paginating `ingest.getQueryResults`.
   */
  async query(
    sql: string,
    options: BigQueryQueryOptions = {},
  ): Promise<BigQueryQueryResult> {
    const requestOptions: RequestOptions = {
      signal: options.signal,
      timeoutMs: options.timeoutMs,
    };
    let latest = await this.#ingest.runQuery(
      {
        query: sql,
        timeout_ms: options.serverTimeoutMs,
        dry_run: options.dryRun ? true : undefined,
        page_size: options.pageSize,
      },
      requestOptions,
    );

    let polls = 0;
    while ((latest.body.state ?? "") === "RUNNING") {
      polls += 1;
      if (polls > MAX_QUERY_POLLS) {
        throw new MedallionError(
          `Medallion query polling exceeded ${MAX_QUERY_POLLS} attempts without completing.`,
          { code: "MEDALLION_QUERY_POLL_LIMIT", requestId: latest.requestId },
        );
      }
      await this.#ingest.waitBeforeQueryPoll(polls, latest, requestOptions);
      latest = await this.#ingest.getQueryResults(
        { name: latest.body.name ?? "", page_size: options.pageSize },
        requestOptions,
      );
    }

    assertQuerySucceeded(latest.body, latest.requestId);
    const queryName = latest.body.name || undefined;
    const columns: TableColumn[] = (latest.body.schema?.columns ?? []).map(
      (column) => ({
        name: column.name ?? "",
        type: column.type ?? "",
        nullable: column.nullable === true,
      }),
    );
    const totalRows = nonNegativeCount(
      latest.body.total_rows,
      "query.totalRows",
      latest.requestId,
    );

    const rows: Record<string, unknown>[] = [];
    const seenTokens = new Set<string>();
    let page = latest.body;
    let requestId = latest.requestId;
    let pages = 0;
    for (;;) {
      pages += 1;
      assertIteratorPageWithinLimit(pages);
      for (const row of page.rows ?? []) rows.push(row);
      const next = page.next_page_token ?? "";
      if (next.length === 0) break;
      if (queryName === undefined) {
        throw invalidIngestResponse(
          "Medallion returned a continuation token without a query resource name.",
          requestId,
        );
      }
      if (seenTokens.has(next)) throw repeatedCursor();
      seenTokens.add(next);
      const nextPage = await this.#ingest.getQueryResults(
        { name: queryName, page_token: next, page_size: options.pageSize },
        requestOptions,
      );
      assertQuerySucceeded(nextPage.body, nextPage.requestId);
      page = nextPage.body;
      requestId = nextPage.requestId;
    }

    return {
      requestId,
      queryName,
      columns,
      rows,
      totalRows,
      dryRun: options.dryRun === true,
    };
  }
}

export interface TrackCompatOptions {
  /** Reverse-DNS prefix for emitted CloudEvent types. Defaults to "io.jimtech.medallion". */
  namespace?: string;
  /** CloudEvents source URI/URN. Defaults to "urn:medallion:sdk:track". */
  source?: string;
  /** Optional target table override. */
  tableName?: string;
}

export interface TrackEventInput {
  event: string;
  userId?: string;
  anonymousId?: string;
  properties?: Record<string, unknown>;
  messageId?: string;
  timestamp?: string | Date;
  traceparent?: string;
  extensions?: Record<string, CloudEventExtensionValue>;
}

export interface IdentifyEventInput {
  userId: string;
  traits?: Record<string, unknown>;
  messageId?: string;
  timestamp?: string | Date;
  traceparent?: string;
  extensions?: Record<string, CloudEventExtensionValue>;
}

/**
 * Thin Segment / analytics-style event adapter translating `track` and
 * `identify` calls into CNCF CloudEvents v1.0 published via
 * `CloudEventsPublisher`.
 */
export class TrackCompatAdapter {
  readonly #publisher: CloudEventsPublisher;
  readonly #namespace: string;
  readonly #source: string;
  readonly #tableName?: string;

  constructor(
    publisher: CloudEventsPublisher,
    options: TrackCompatOptions = {},
  ) {
    this.#publisher = publisher;
    const ns = options.namespace ?? DEFAULT_TRACK_NAMESPACE;
    if (typeof ns !== "string" || !NAMESPACE_PATTERN.test(ns)) {
      throw new MedallionError(
        `TrackCompatAdapter namespace must match ${NAMESPACE_PATTERN.source}.`,
        { code: "MEDALLION_INVALID_OPTIONS" },
      );
    }
    this.#namespace = ns;
    this.#source = options.source ?? DEFAULT_TRACK_SOURCE;
    this.#tableName = options.tableName;
  }

  /**
   * Translate a Segment-style `track` event to a CNCF CloudEvent v1.0
   * (`<namespace>.track.<normalized_event>.v1`) and publish it through
   * `CloudEventsPublisher`.
   */
  async track(
    input: TrackEventInput,
    options: CloudEventsPublishOptions = {},
  ): Promise<CloudEventsPublishResult> {
    assertNoTopLevelScopeSpoofing(input, "track");
    const normalizedEvent = normalizeTrackEventName(input.event);
    const subject = resolveSubject(input.userId, input.anonymousId, "track");
    return this.#publisher.publish(
      [
        {
          specversion: "1.0",
          id: input.messageId,
          source: this.#source,
          type: `${this.#namespace}.track.${normalizedEvent}.v1`,
          subject,
          time: input.timestamp,
          traceparent: input.traceparent,
          data: input.properties ?? {},
          extensions: input.extensions,
        },
      ],
      {
        ...options,
        tableName: options.tableName ?? this.#tableName,
      },
    );
  }

  /**
   * Translate a Segment-style `identify` event to a CNCF CloudEvent v1.0
   * (`<namespace>.identify.v1`) and publish it through `CloudEventsPublisher`.
   */
  async identify(
    input: IdentifyEventInput,
    options: CloudEventsPublishOptions = {},
  ): Promise<CloudEventsPublishResult> {
    assertNoTopLevelScopeSpoofing(input, "identify");
    const subject = resolveSubject(input.userId, undefined, "identify");
    return this.#publisher.publish(
      [
        {
          specversion: "1.0",
          id: input.messageId,
          source: this.#source,
          type: `${this.#namespace}.identify.v1`,
          subject,
          time: input.timestamp,
          traceparent: input.traceparent,
          data: input.traits ?? {},
          extensions: input.extensions,
        },
      ],
      {
        ...options,
        tableName: options.tableName ?? this.#tableName,
      },
    );
  }
}

export function normalizeTrackEventName(event: string): string {
  if (typeof event !== "string") {
    throw new MedallionError("track.event must be a non-empty string.", {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  const normalized = event
    .trim()
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "_")
    .replace(/^_+|_+$/g, "");
  if (
    normalized.length === 0 ||
    normalized.length > MAX_NORMALIZED_EVENT_LENGTH
  ) {
    throw new MedallionError(
      "track.event must normalize to a non-empty lowercase identifier.",
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return normalized;
}

function assertNoTopLevelScopeSpoofing(input: unknown, method: string): void {
  if (input === null || typeof input !== "object" || Array.isArray(input)) {
    throw new MedallionError(`${method} input must be a plain object.`, {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  for (const key of Object.keys(input as Record<string, unknown>)) {
    assertNoScopeSpoofingAttribute(key, `${method}.${key}`);
  }
}

function resolveSubject(
  userId: unknown,
  anonymousId: unknown,
  method: string,
): string {
  const candidate =
    typeof userId === "string" && userId.trim().length > 0
      ? userId
      : typeof anonymousId === "string" && anonymousId.trim().length > 0
        ? anonymousId
        : undefined;
  if (candidate === undefined) {
    throw new MedallionError(`${method} requires a non-empty userId.`, {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  return candidate;
}

function deriveInsertAllIdempotencyKey(
  bareTableId: string,
  canonicalRows: readonly string[],
  insertIds: readonly (string | undefined)[] | undefined,
): string {
  if (
    insertIds !== undefined &&
    insertIds.length === canonicalRows.length &&
    insertIds.every(
      (id): id is string => typeof id === "string" && id.length > 0,
    )
  ) {
    return idempotencyKeyFromParts("bq-insertall", bareTableId, ...insertIds);
  }
  const hash = createHash("sha256");
  hash.update(bareTableId, "utf8");
  for (let index = 0; index < canonicalRows.length; index += 1) {
    hash.update("\x1e");
    hash.update(insertIds?.[index] ?? "", "utf8");
    hash.update("\x1f");
    hash.update(canonicalRows[index] ?? "", "utf8");
  }
  return idempotencyKeyFromParts(
    "bq-insertall",
    bareTableId,
    hash.digest("hex"),
  );
}

function assertQuerySucceeded(
  body: IngestQueryResponse,
  requestId: string | undefined,
): void {
  const state = body.state ?? "";
  if (state === "SUCCEEDED") return;
  if (state === "FAILED") {
    throw new MedallionError(
      body.error?.message || "Medallion reported the query as failed.",
      { code: "MEDALLION_QUERY_FAILED", requestId },
    );
  }
  throw invalidIngestResponse(
    "Medallion reported a settled query as still running.",
    requestId,
  );
}
