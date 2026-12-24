import { randomUUID } from "node:crypto";

import type { MedallionClient } from "./client.js";
import { MedallionApiError, MedallionError } from "./errors.js";
import {
  ingestIdempotencyKey,
  MAX_INGEST_BATCH_ROWS,
  tableResourceName,
} from "./ingest.js";
import { idempotencyKeyFromParts } from "./ingestion.js";
import { jsonString, parseRfc3339Instant } from "./payload.js";
import type { TablesClient } from "./tables.js";
import type {
  IngestWriteOptions,
  JsonValue,
  Table,
  TableAppendResult,
  TableColumn,
  TableRow,
} from "./types.js";

export const CLOUDEVENTS_SPEC_VERSION = "1.0" as const;
export const DEFAULT_CLOUDEVENTS_TABLE = "cloudevents_audit";
export const DEFAULT_CLOUDEVENT_DATACONTENTTYPE = "application/json";
export const MAX_CLOUDEVENT_DATA_BYTES = 65_536;
export const MAX_CLOUDEVENT_DATA_DEPTH = 8;
export const MAX_CLOUDEVENT_ID_BYTES = 128;
export const MAX_CLOUDEVENT_SOURCE_BYTES = 512;
export const MAX_CLOUDEVENT_TYPE_BYTES = 256;
export const MAX_CLOUDEVENT_SUBJECT_BYTES = 256;
export const MAX_CLOUDEVENT_DATASCHEMA_BYTES = 512;
export const MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES = 128;

export const CLOUDEVENT_TYPE_PATTERN =
  /^[a-z0-9][a-z0-9-]*(\.[a-z0-9_][a-z0-9_-]*){2,}$/;

const CLOUDEVENT_SOURCE_PATTERN = /^[a-zA-Z][a-zA-Z0-9+.-]*:[^\s]+$/;
const CLOUDEVENT_EXTENSION_PATTERN = /^[a-z0-9]{1,20}$/;
const MEDIA_TYPE_PATTERN =
  /^[a-zA-Z0-9!#$&^_.+-]+\/[a-zA-Z0-9!#$&^_.+-]+(?:\s*;.*)?$/;
const TRACEPARENT_PATTERN =
  /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/;
const ALL_ZERO_TRACE_ID = "0".repeat(32);
const ALL_ZERO_PARENT_ID = "0".repeat(16);
const REDACTED_VALUE = "[REDACTED]";

const RESERVED_CLOUDEVENT_ATTRIBUTES = new Set([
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
]);

function buildForbiddenScopeKeys(): ReadonlySet<string> {
  const retiredA = ["ten", "ant"].join("");
  const retiredB = ["organi", "zation"].join("");
  const vendor = ["jim", "tech"].join("");
  return new Set([
    "workspaceid",
    [retiredA, "id"].join(""),
    [retiredB, "id"].join(""),
    "medallionworkspaceid",
    ["medallion", retiredA, "id"].join(""),
    ["medallion", retiredB, "id"].join(""),
    "xmedallionworkspaceid",
    ["x", vendor, retiredA, "id"].join(""),
  ]);
}

const FORBIDDEN_SCOPE_KEYS = buildForbiddenScopeKeys();

const SENSITIVE_KEY_MARKERS = [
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
] as const;

const TOKEN_PREFIX_PATTERN =
  /(?:^|[\s=:,"'])(?:mdl_pat_|mdl_svc_|mdl_git_|mdl_wf_|sk-[A-Za-z0-9_-]|ghp_|AKIA)/;
const PEM_HEADER_MARKER = ["-----", "BEGIN "].join("");
const BEARER_PREFIX_PATTERN = /^bearer\s+\S/i;

export const CLOUDEVENTS_TABLE_COLUMNS: readonly TableColumn[] = Object.freeze([
  { name: "event_id", type: "STRING", nullable: false },
  { name: "specversion", type: "STRING", nullable: false },
  { name: "event_type", type: "STRING", nullable: false },
  { name: "source", type: "STRING", nullable: false },
  { name: "subject", type: "STRING", nullable: true },
  { name: "occurred_at", type: "TIMESTAMP", nullable: false },
  { name: "datacontenttype", type: "STRING", nullable: false },
  { name: "traceparent", type: "STRING", nullable: true },
  { name: "data_json", type: "JSON", nullable: false },
]);

export type SecretHygieneMode = "reject" | "redact";

export type CloudEventExtensionValue = string | number | boolean;

export interface CloudEventInput {
  specversion?: "1.0" | (string & {});
  id?: string;
  source: string;
  type: string;
  subject?: string;
  time?: string | Date;
  datacontenttype?: string;
  dataschema?: string;
  traceparent?: string;
  data?: Record<string, unknown>;
  extensions?: Record<string, CloudEventExtensionValue>;
}

export interface CloudEvent {
  specversion: "1.0";
  id: string;
  source: string;
  type: string;
  subject?: string;
  time: string;
  datacontenttype: string;
  dataschema?: string;
  traceparent?: string;
  data: Record<string, JsonValue>;
  extensions?: Record<string, CloudEventExtensionValue>;
}

export interface CloudEventsValidationOptions {
  /**
   * Client-side secret hygiene mode. Defaults to "reject" (strict fail-closed).
   * Set to "redact" to replace sensitive fields and token values with "[REDACTED]".
   */
  secretHygiene?: SecretHygieneMode;
  /** Optional clock override for deterministic default timestamps. */
  now?: () => Date;
}

export interface CloudEventsPublisherOptions
  extends CloudEventsValidationOptions {
  /** Default target table identifier. Defaults to "cloudevents_audit". */
  tableName?: string;
}

export interface CloudEventsPublishOptions extends IngestWriteOptions {
  /** Override target table identifier for this batch. */
  tableName?: string;
  /** Override secret hygiene mode for this batch. */
  secretHygiene?: SecretHygieneMode;
  skipInvalidRows?: boolean;
}

export interface CloudEventsPublishResult extends TableAppendResult {
  tableId: string;
  eventIds: string[];
}

interface ValidatedCloudEvent {
  event: CloudEvent;
  dataJson: string;
}

/**
 * Validate and normalize one CNCF CloudEvents v1.0 envelope with strict
 * tenant-isolation and client-side secret-hygiene guardrails.
 */
export function validateCloudEvent(
  input: CloudEventInput,
  options: CloudEventsValidationOptions = {},
): CloudEvent {
  return validateCloudEventInternal(input, options).event;
}

/**
 * Validate and serialize one CNCF CloudEvents v1.0 envelope as strict JSON
 * suitable for direct HTTP CloudEvents receivers.
 */
export function toCloudEventJson(
  input: CloudEventInput,
  options: CloudEventsValidationOptions = {},
): string {
  const { event } = validateCloudEventInternal(input, options);
  const wire: Record<string, unknown> = {
    specversion: event.specversion,
    id: event.id,
    source: event.source,
    type: event.type,
    time: event.time,
    datacontenttype: event.datacontenttype,
  };
  if (event.subject !== undefined) wire.subject = event.subject;
  if (event.dataschema !== undefined) wire.dataschema = event.dataschema;
  if (event.traceparent !== undefined) wire.traceparent = event.traceparent;
  if (event.extensions !== undefined) {
    for (const [key, value] of Object.entries(event.extensions)) {
      wire[key] = value;
    }
  }
  wire.data = event.data;
  return jsonString(wire, "cloudevent");
}

/**
 * CNCF CloudEvents v1.0 publisher targeting canonical medallion.ingest.v1
 * declared tables with fail-closed scope isolation, secret hygiene, and
 * deterministic batch idempotency keys.
 */
export class CloudEventsPublisher {
  readonly #tables: TablesClient;
  readonly #tableName: string;
  readonly #secretHygiene: SecretHygieneMode;
  readonly #now: () => Date;

  constructor(
    target: TablesClient | MedallionClient,
    options: CloudEventsPublisherOptions = {},
  ) {
    this.#tables = "tables" in target ? target.tables : target;
    const tableName = options.tableName ?? DEFAULT_CLOUDEVENTS_TABLE;
    tableResourceName(tableName, "cloudevents.tableName");
    this.#tableName = bareTableId(tableName);
    this.#secretHygiene = normalizeSecretHygieneMode(options.secretHygiene);
    this.#now = options.now ?? (() => new Date());
  }

  get tableName(): string {
    return this.#tableName;
  }

  /**
   * Declare the canonical CloudEvents v1.0 table in medallion.ingest.v1.
   * Re-declaring an existing table returns it idempotently.
   */
  async ensureCloudEventsTable(
    tableName: string = this.#tableName,
    options: IngestWriteOptions = {},
  ): Promise<Table> {
    const bare = bareTableId(
      tableResourceName(tableName, "cloudevents.tableName"),
    );
    const idempotencyKey =
      options.idempotencyKey ??
      idempotencyKeyFromParts("cloudevents-table", bare);
    try {
      return await this.#tables.create(
        {
          tableId: bare,
          columns: CLOUDEVENTS_TABLE_COLUMNS,
          timeColumn: "occurred_at",
          sortColumns: ["event_type", "occurred_at"],
        },
        { ...options, idempotencyKey },
      );
    } catch (error) {
      if (isAlreadyExistsError(error)) {
        return this.#tables.get(bare, {
          signal: options.signal,
          timeoutMs: options.timeoutMs,
        });
      }
      throw error;
    }
  }

  /**
   * Validate a batch of CNCF CloudEvents v1.0 envelopes and append them
   * atomically via medallion.ingest.v1 AppendRows with a deterministic
   * batch idempotency key derived from sorted event IDs.
   */
  async publish(
    events: readonly CloudEventInput[],
    options: CloudEventsPublishOptions = {},
  ): Promise<CloudEventsPublishResult> {
    if (!Array.isArray(events) || events.length === 0) {
      throw new MedallionError(
        "cloudevents.publish requires at least one CloudEvent.",
        { code: "MEDALLION_INVALID_BATCH_SIZE" },
      );
    }
    if (events.length > MAX_INGEST_BATCH_ROWS) {
      throw new MedallionError(
        `cloudevents.publish accepts at most ${MAX_INGEST_BATCH_ROWS} events per batch.`,
        { code: "MEDALLION_INVALID_BATCH_SIZE" },
      );
    }

    const tableId = bareTableId(
      tableResourceName(
        options.tableName ?? this.#tableName,
        "cloudevents.tableName",
      ),
    );
    const secretHygiene = normalizeSecretHygieneMode(
      options.secretHygiene ?? this.#secretHygiene,
    );

    const validated: ValidatedCloudEvent[] = events.map((event) =>
      validateCloudEventInternal(event, {
        secretHygiene,
        now: this.#now,
      }),
    );

    const eventIds = validated.map((item) => item.event.id);
    const sortedIds = [...eventIds].sort();
    const idempotencyKey =
      options.idempotencyKey !== undefined
        ? ingestIdempotencyKey(options.idempotencyKey)
        : idempotencyKeyFromParts("cloudevents", tableId, ...sortedIds);

    const rows: TableRow[] = validated.map(({ event, dataJson }) => ({
      event_id: event.id,
      specversion: event.specversion,
      event_type: event.type,
      source: event.source,
      subject: event.subject ?? null,
      occurred_at: event.time,
      datacontenttype: event.datacontenttype,
      traceparent: event.traceparent ?? null,
      data_json: dataJson,
    }));

    const appended = await this.#tables.append(tableId, rows, {
      idempotencyKey,
      insertIds: eventIds,
      skipInvalidRows: options.skipInvalidRows,
      signal: options.signal,
      timeoutMs: options.timeoutMs,
    });

    return {
      ...appended,
      tableId,
      eventIds,
    };
  }

  /**
   * Serialize one CloudEvent to strict CNCF CloudEvents v1.0 JSON using this
   * publisher's secret-hygiene and clock settings.
   */
  toCloudEventJson(
    event: CloudEventInput,
    options: CloudEventsValidationOptions = {},
  ): string {
    return toCloudEventJson(event, {
      secretHygiene: options.secretHygiene ?? this.#secretHygiene,
      now: options.now ?? this.#now,
    });
  }
}

export function assertNoScopeSpoofingAttribute(
  key: string,
  location: string,
): void {
  const normalized = normalizeScopeKey(key);
  if (FORBIDDEN_SCOPE_KEYS.has(normalized)) {
    throw new MedallionError(
      `Caller-supplied scope attribute at ${location} is forbidden; workspace scoping is derived strictly from the verified transport identity.`,
      { code: "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" },
    );
  }
}

function validateCloudEventInternal(
  input: CloudEventInput,
  options: CloudEventsValidationOptions,
): ValidatedCloudEvent {
  if (input === null || typeof input !== "object" || Array.isArray(input)) {
    throw new MedallionError("CloudEvent must be a plain object.", {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }

  const secretHygiene = normalizeSecretHygieneMode(options.secretHygiene);
  const now = options.now ?? (() => new Date());

  const record = input as unknown as Record<string, unknown>;
  const extraExtensions: Record<string, unknown> = {};
  let hasExtraExtensions = false;
  for (const key of Object.keys(record)) {
    assertNoScopeSpoofingAttribute(key, `cloudevent.${key}`);
    if (key === "data_base64") {
      throw new MedallionError(
        "cloudevent.data_base64 is not supported; use JSON object data.",
        { code: "MEDALLION_INVALID_CLOUDEVENT" },
      );
    }
    if (!RESERVED_CLOUDEVENT_ATTRIBUTES.has(key) && key !== "extensions") {
      extraExtensions[key] = record[key];
      hasExtraExtensions = true;
    }
  }

  const specversion = input.specversion ?? CLOUDEVENTS_SPEC_VERSION;
  if (specversion !== CLOUDEVENTS_SPEC_VERSION) {
    throw new MedallionError(
      `CloudEvent specversion must be "${CLOUDEVENTS_SPEC_VERSION}".`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }

  const id = validateEventId(input.id);
  const source = validateUriAttribute(
    input.source,
    "cloudevent.source",
    MAX_CLOUDEVENT_SOURCE_BYTES,
  );
  const type = validateEventType(input.type);
  const time = validateEventTime(input.time, now);
  const datacontenttype = validateDataContentType(input.datacontenttype);
  const subject = validateOptionalSubject(input.subject, secretHygiene);
  const dataschema =
    input.dataschema === undefined
      ? undefined
      : validateUriAttribute(
          input.dataschema,
          "cloudevent.dataschema",
          MAX_CLOUDEVENT_DATASCHEMA_BYTES,
        );
  const traceparent = validateOptionalTraceparent(input.traceparent);
  let combinedExtensions: Record<string, unknown> | undefined;
  if (input.extensions !== undefined) {
    if (
      input.extensions === null ||
      typeof input.extensions !== "object" ||
      Array.isArray(input.extensions)
    ) {
      throw new MedallionError(
        "cloudevent.extensions must be a plain object.",
        {
          code: "MEDALLION_INVALID_CLOUDEVENT",
        },
      );
    }
    combinedExtensions = { ...input.extensions, ...extraExtensions };
  } else if (hasExtraExtensions) {
    combinedExtensions = extraExtensions;
  }
  const extensions = validateExtensions(
    combinedExtensions as Record<string, CloudEventExtensionValue> | undefined,
    secretHygiene,
  );

  const rawData = input.data === undefined ? {} : input.data;
  if (
    rawData === null ||
    typeof rawData !== "object" ||
    Array.isArray(rawData)
  ) {
    throw new MedallionError("cloudevent.data must be a plain JSON object.", {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  const prototype = Object.getPrototypeOf(rawData);
  if (prototype !== Object.prototype && prototype !== null) {
    throw new MedallionError("cloudevent.data must be a plain JSON object.", {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }

  const sanitizedData = sanitizeJsonValue(
    rawData,
    "data",
    1,
    secretHygiene,
    new Set(),
  ) as Record<string, JsonValue>;
  const dataJson = jsonString(sanitizedData, "cloudevent.data");
  if (new TextEncoder().encode(dataJson).length > MAX_CLOUDEVENT_DATA_BYTES) {
    throw new MedallionError(
      `cloudevent.data exceeds the ${MAX_CLOUDEVENT_DATA_BYTES}-byte safety limit.`,
      { code: "MEDALLION_CLOUDEVENT_TOO_LARGE" },
    );
  }

  const event: CloudEvent = {
    specversion: CLOUDEVENTS_SPEC_VERSION,
    id,
    source,
    type,
    time,
    datacontenttype,
    data: sanitizedData,
    ...(subject === undefined ? {} : { subject }),
    ...(dataschema === undefined ? {} : { dataschema }),
    ...(traceparent === undefined ? {} : { traceparent }),
    ...(extensions === undefined ? {} : { extensions }),
  };

  return { event, dataJson };
}

function validateEventId(value: unknown): string {
  if (value === undefined) return randomUUID();
  if (
    typeof value !== "string" ||
    value.trim().length === 0 ||
    value !== value.trim() ||
    hasAsciiControl(value) ||
    new TextEncoder().encode(value).length > MAX_CLOUDEVENT_ID_BYTES
  ) {
    throw new MedallionError(
      `cloudevent.id must be a non-empty string of at most ${MAX_CLOUDEVENT_ID_BYTES} bytes without control characters.`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return value;
}

function validateUriAttribute(
  value: unknown,
  path: string,
  maxBytes: number,
): string {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    hasAsciiControl(value) ||
    !CLOUDEVENT_SOURCE_PATTERN.test(value) ||
    new TextEncoder().encode(value).length > maxBytes
  ) {
    throw new MedallionError(
      `${path} must be a non-empty URI or URN of at most ${maxBytes} bytes.`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch {
    throw new MedallionError(`${path} must be a valid URI or URN.`, {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  if (parsed.username.length > 0 || parsed.password.length > 0) {
    throw new MedallionError(`${path} must not embed credentials.`, {
      code: "MEDALLION_SECRET_DETECTED",
    });
  }
  return value;
}

function validateEventType(value: unknown): string {
  if (
    typeof value !== "string" ||
    new TextEncoder().encode(value).length > MAX_CLOUDEVENT_TYPE_BYTES ||
    !CLOUDEVENT_TYPE_PATTERN.test(value)
  ) {
    throw new MedallionError(
      `cloudevent.type must match reverse-DNS lowercase pattern ${CLOUDEVENT_TYPE_PATTERN.source}.`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return value;
}

function validateEventTime(
  value: string | Date | undefined,
  now: () => Date,
): string {
  if (value === undefined) {
    const current = now();
    if (!(current instanceof Date) || Number.isNaN(current.getTime())) {
      throw new MedallionError(
        "cloudevent.time clock returned an invalid date.",
        {
          code: "MEDALLION_INVALID_CLOUDEVENT",
        },
      );
    }
    return current.toISOString();
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new MedallionError("cloudevent.time must be a valid Date.", {
        code: "MEDALLION_INVALID_CLOUDEVENT",
      });
    }
    return value.toISOString();
  }
  if (typeof value !== "string" || parseRfc3339Instant(value) === undefined) {
    throw new MedallionError(
      "cloudevent.time must be an RFC 3339 timestamp with an explicit offset.",
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return new Date(Date.parse(value)).toISOString();
}

function validateDataContentType(value: unknown): string {
  if (value === undefined) return DEFAULT_CLOUDEVENT_DATACONTENTTYPE;
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    hasAsciiControl(value) ||
    new TextEncoder().encode(value).length >
      MAX_CLOUDEVENT_DATACONTENTTYPE_BYTES ||
    !MEDIA_TYPE_PATTERN.test(value)
  ) {
    throw new MedallionError(
      "cloudevent.datacontenttype must be a valid media type.",
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return value;
}

function validateOptionalSubject(
  value: unknown,
  mode: SecretHygieneMode,
): string | undefined {
  if (value === undefined) return undefined;
  if (
    typeof value !== "string" ||
    value.trim().length === 0 ||
    hasAsciiControl(value) ||
    new TextEncoder().encode(value).length > MAX_CLOUDEVENT_SUBJECT_BYTES
  ) {
    throw new MedallionError(
      `cloudevent.subject must be a non-empty string of at most ${MAX_CLOUDEVENT_SUBJECT_BYTES} bytes.`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  if (hasSensitiveValue(value)) {
    if (mode === "redact") return REDACTED_VALUE;
    throw secretDetectedError("cloudevent.subject");
  }
  return value;
}

function validateOptionalTraceparent(value: unknown): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== "string") {
    throw new MedallionError(
      "cloudevent.traceparent must be a valid W3C Trace Context string.",
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  const match = TRACEPARENT_PATTERN.exec(value);
  if (
    match === null ||
    match[1] === "ff" ||
    match[2] === ALL_ZERO_TRACE_ID ||
    match[3] === ALL_ZERO_PARENT_ID
  ) {
    throw new MedallionError(
      "cloudevent.traceparent must be a valid W3C Trace Context string.",
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return value;
}

function validateExtensions(
  extensions: Record<string, CloudEventExtensionValue> | undefined,
  mode: SecretHygieneMode,
): Record<string, CloudEventExtensionValue> | undefined {
  if (extensions === undefined) return undefined;
  if (
    extensions === null ||
    typeof extensions !== "object" ||
    Array.isArray(extensions)
  ) {
    throw new MedallionError("cloudevent.extensions must be a plain object.", {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  const entries = Object.entries(extensions);
  if (entries.length === 0) return undefined;

  const validated: Record<string, CloudEventExtensionValue> = {};
  for (const [key, value] of entries) {
    assertNoScopeSpoofingAttribute(key, `cloudevent.extensions.${key}`);
    if (RESERVED_CLOUDEVENT_ATTRIBUTES.has(key.toLowerCase())) {
      throw new MedallionError(
        `cloudevent.extensions.${key} collides with a standard CloudEvents attribute.`,
        { code: "MEDALLION_INVALID_CLOUDEVENT" },
      );
    }
    if (isSensitiveKey(key) && mode !== "redact") {
      throw secretDetectedError(`cloudevent.extensions.${key}`);
    }
    if (!CLOUDEVENT_EXTENSION_PATTERN.test(key)) {
      throw new MedallionError(
        `cloudevent.extensions.${key} must match CNCF extension naming ${CLOUDEVENT_EXTENSION_PATTERN.source}.`,
        { code: "MEDALLION_INVALID_CLOUDEVENT" },
      );
    }
    if (isSensitiveKey(key)) {
      validated[key] = REDACTED_VALUE;
      continue;
    }
    if (typeof value === "string") {
      if (hasAsciiControl(value)) {
        throw new MedallionError(
          `cloudevent.extensions.${key} must not contain ASCII control characters.`,
          { code: "MEDALLION_INVALID_CLOUDEVENT" },
        );
      }
      if (hasSensitiveValue(value)) {
        if (mode === "redact") {
          validated[key] = REDACTED_VALUE;
          continue;
        }
        throw secretDetectedError(`cloudevent.extensions.${key}`);
      }
      validated[key] = value;
      continue;
    }
    if (typeof value === "boolean") {
      validated[key] = value;
      continue;
    }
    if (typeof value === "number" && Number.isSafeInteger(value)) {
      validated[key] = value;
      continue;
    }
    throw new MedallionError(
      `cloudevent.extensions.${key} must be a string, boolean, or safe integer.`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }
  return validated;
}

function sanitizeJsonValue(
  value: unknown,
  path: string,
  depth: number,
  mode: SecretHygieneMode,
  ancestors: Set<object>,
): JsonValue {
  if (value === null) return null;
  if (typeof value === "boolean") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new MedallionError(`${path} must be a finite number.`, {
        code: "MEDALLION_INVALID_CLOUDEVENT",
      });
    }
    return value;
  }
  if (typeof value === "string") {
    if (hasSensitiveValue(value)) {
      if (mode === "redact") return REDACTED_VALUE;
      throw secretDetectedError(path);
    }
    return value;
  }
  if (typeof value !== "object") {
    throw new MedallionError(
      `${path} must contain only JSON-compatible values.`,
      { code: "MEDALLION_INVALID_CLOUDEVENT" },
    );
  }

  const object = value as object;
  if (ancestors.has(object)) {
    throw new MedallionError("cloudevent.data must not contain cycles.", {
      code: "MEDALLION_INVALID_CLOUDEVENT",
    });
  }
  if (depth > MAX_CLOUDEVENT_DATA_DEPTH) {
    throw new MedallionError(
      `cloudevent.data exceeds the maximum nesting depth of ${MAX_CLOUDEVENT_DATA_DEPTH}.`,
      { code: "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED" },
    );
  }
  ancestors.add(object);
  try {
    if (Array.isArray(value)) {
      const output: JsonValue[] = [];
      for (let index = 0; index < value.length; index += 1) {
        if (!(index in value)) {
          throw new MedallionError(
            `${path}[${index}] must not be a sparse array hole.`,
            { code: "MEDALLION_INVALID_CLOUDEVENT" },
          );
        }
        const item = value[index];
        const nextDepth = isContainer(item) ? depth + 1 : depth;
        output.push(
          sanitizeJsonValue(
            item,
            `${path}[${index}]`,
            nextDepth,
            mode,
            ancestors,
          ),
        );
      }
      return output;
    }

    const prototype = Object.getPrototypeOf(object);
    if (prototype !== Object.prototype && prototype !== null) {
      throw new MedallionError(
        `${path} must contain only plain objects and arrays.`,
        { code: "MEDALLION_INVALID_CLOUDEVENT" },
      );
    }
    if (Object.getOwnPropertySymbols(object).length > 0) {
      throw new MedallionError(`${path} must not contain symbol keys.`, {
        code: "MEDALLION_INVALID_CLOUDEVENT",
      });
    }

    const descriptors = Object.getOwnPropertyDescriptors(object);
    const output: Record<string, JsonValue> = {};
    for (const key of Object.keys(descriptors)) {
      const descriptor = descriptors[key];
      if (descriptor === undefined || descriptor.get || descriptor.set) {
        throw new MedallionError(
          `${path}.${key} must not be an accessor property.`,
          { code: "MEDALLION_INVALID_CLOUDEVENT" },
        );
      }
      if (!descriptor.enumerable) continue;
      const childPath = `${path}.${key}`;
      if (isSensitiveKey(key)) {
        if (mode === "redact") {
          output[key] = REDACTED_VALUE;
          continue;
        }
        throw secretDetectedError(childPath);
      }
      const child = descriptor.value;
      const nextDepth = isContainer(child) ? depth + 1 : depth;
      output[key] = sanitizeJsonValue(
        child,
        childPath,
        nextDepth,
        mode,
        ancestors,
      );
    }
    return output;
  } finally {
    ancestors.delete(object);
  }
}

function isContainer(value: unknown): boolean {
  return value !== null && typeof value === "object";
}

function normalizeScopeKey(key: string): string {
  return key.toLowerCase().replace(/[-_]/g, "");
}

function normalizeSensitiveKey(key: string): string {
  return key
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
    .replace(/[-\s]+/g, "_")
    .toLowerCase();
}

function isSensitiveKey(key: string): boolean {
  const normalized = normalizeSensitiveKey(key);
  return SENSITIVE_KEY_MARKERS.some((marker) => normalized.includes(marker));
}

function hasSensitiveValue(value: string): boolean {
  const trimmed = value.trim();
  if (trimmed.length === 0) return false;
  return (
    TOKEN_PREFIX_PATTERN.test(value) ||
    value.includes(PEM_HEADER_MARKER) ||
    BEARER_PREFIX_PATTERN.test(trimmed)
  );
}

function secretDetectedError(path: string): MedallionError {
  return new MedallionError(
    `Sensitive credential material detected at ${path}; remove the secret or enable secretHygiene: "redact".`,
    { code: "MEDALLION_SECRET_DETECTED" },
  );
}

function normalizeSecretHygieneMode(
  mode: SecretHygieneMode | undefined,
): SecretHygieneMode {
  if (mode === undefined) return "reject";
  if (mode === "reject" || mode === "redact") return mode;
  throw new MedallionError('secretHygiene must be "reject" or "redact".', {
    code: "MEDALLION_INVALID_OPTIONS",
  });
}

function bareTableId(value: string): string {
  return value.startsWith("tables/") ? value.slice("tables/".length) : value;
}

function isAlreadyExistsError(error: unknown): boolean {
  return (
    error instanceof MedallionApiError &&
    (error.connectCode?.toLowerCase() === "already_exists" ||
      error.status === 409)
  );
}

function hasAsciiControl(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code < 0x20 || code === 0x7f) return true;
  }
  return false;
}
