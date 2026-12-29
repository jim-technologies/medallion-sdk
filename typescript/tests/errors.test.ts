import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";

import { medallionApiErrorFromEnvelope } from "../src/errors.js";
import {
  isRetryableConnectError,
  type KnownConnectErrorReason,
  MedallionApiError,
} from "../src/index.js";

const REASON_RETRY_POLICY = {
  AUTHORIZATION_DEPENDENCY_UNAVAILABLE: ["unavailable", true],
  BACKPRESSURE: ["resource_exhausted", true],
  CAPABILITY_UNAVAILABLE: ["failed_precondition", false],
  FEATURE_NOT_ENTITLED: ["failed_precondition", false],
  IDEMPOTENCY_MISMATCH: ["already_exists", false],
  INTEGRATION_UNAVAILABLE: ["unavailable", true],
  WORKSPACE_SELECTOR_CONFLICT: ["invalid_argument", false],
} satisfies Record<KnownConnectErrorReason, readonly [string, boolean]>;

describe("structured error retry policy", () => {
  it("matches the complete frozen ErrorInfo reason inventory", () => {
    expect(Object.keys(REASON_RETRY_POLICY).sort()).toEqual([
      "AUTHORIZATION_DEPENDENCY_UNAVAILABLE",
      "BACKPRESSURE",
      "CAPABILITY_UNAVAILABLE",
      "FEATURE_NOT_ENTITLED",
      "IDEMPOTENCY_MISMATCH",
      "INTEGRATION_UNAVAILABLE",
      "WORKSPACE_SELECTOR_CONFLICT",
    ]);
    for (const [reason, [connectCode, retryable]] of Object.entries(
      REASON_RETRY_POLICY,
    )) {
      const error = new MedallionApiError("safe", {
        status: 503,
        connectCode,
        errorInfoDomain: "medallion.jimtech.io",
        errorInfoReason: reason as KnownConnectErrorReason,
      });
      expect(isRetryableConnectError(error, true), reason).toBe(retryable);
      expect(isRetryableConnectError(error, false), reason).toBe(false);
    }
  });

  it("fails closed when a known reason has the wrong Connect code", () => {
    const error = new MedallionApiError("safe", {
      status: 503,
      connectCode: "unavailable",
      errorInfoDomain: "medallion.jimtech.io",
      errorInfoReason: "BACKPRESSURE",
    });
    expect(isRetryableConnectError(error, true)).toBe(false);
  });

  it("preserves unknown reasons without blindly retrying them", () => {
    const error = new MedallionApiError("safe", {
      status: 503,
      connectCode: "unavailable",
      errorInfoDomain: "medallion.jimtech.io",
      errorInfoReason: "FUTURE_REASON",
    });
    expect(isRetryableConnectError(error, true)).toBe(false);
    expect(error.errorInfoReason).toBe("FUTURE_REASON");
  });

  it("does not apply a known reason from an untrusted domain", () => {
    const error = new MedallionApiError("safe", {
      status: 503,
      connectCode: "unavailable",
      errorInfoDomain: "example.invalid",
      errorInfoReason: "BACKPRESSURE",
    });
    expect(isRetryableConnectError(error, true)).toBe(false);
  });

  it("uses conservative Connect and HTTP fallbacks only without ErrorInfo", () => {
    for (const connectCode of [
      "deadline_exceeded",
      "resource_exhausted",
      "unavailable",
    ]) {
      expect(
        isRetryableConnectError(
          new MedallionApiError("safe", { status: 400, connectCode }),
          true,
        ),
        connectCode,
      ).toBe(true);
    }
    for (const connectCode of ["aborted", "permission_denied", "unknown"]) {
      expect(
        isRetryableConnectError(
          new MedallionApiError("safe", {
            status: 503,
            connectCode,
          }),
          true,
        ),
        connectCode,
      ).toBe(false);
    }
    for (const status of [408, 429, 502, 503, 504]) {
      expect(
        isRetryableConnectError(
          new MedallionApiError("safe", { status }),
          true,
        ),
        String(status),
      ).toBe(true);
    }
  });

  it("decodes URL-safe base64 ErrorInfo, rejects invalid base64, and redacts URL-safe or plaintext secret details", () => {
    for (const [encoded, expectedReason] of [
      ["CgM_Pz8SFG1lZGFsbGlvbi5qaW10ZWNoLmlv", "???"],
      ["CgM-Pj4SFG1lZGFsbGlvbi5qaW10ZWNoLmlv", ">>>"],
    ] as const) {
      const error = medallionApiErrorFromEnvelope(400, "req_1", {
        code: "invalid_argument",
        details: [{ type: "google.rpc.ErrorInfo", value: encoded }],
      });
      expect(error.errorInfoDomain).toBe("medallion.jimtech.io");
      expect(error.errorInfoReason).toBe(expectedReason);
    }

    for (const invalid of [
      "CgM_Pz8 SFG1lZGFsbGlvbi5qaW10ZWNoLmlv",
      "CgM_Pz8!SFG1lZGFsbGlvbi5qaW10ZWNoLmlv",
      "CgM+Pz8_SFG1lZGFsbGlvbi5qaW10ZWNoLmlv",
      "ab=",
    ]) {
      const error = medallionApiErrorFromEnvelope(400, "req_2", {
        code: "invalid_argument",
        details: [{ type: "google.rpc.ErrorInfo", value: invalid }],
      });
      expect(error.errorInfoDomain, invalid).toBeUndefined();
      expect(error.errorInfoReason, invalid).toBeUndefined();
    }

    const secret = "secret-api-key";
    const urlsafeWithUnderscore = Buffer.from(
      `echo??${secret}`,
      "utf8",
    ).toString("base64url");
    expect(urlsafeWithUnderscore).toContain("_");

    const redacted = medallionApiErrorFromEnvelope(
      400,
      "req_3",
      {
        code: "invalid_argument",
        details: [
          { type: "future.example.UrlSafe", value: urlsafeWithUnderscore },
          { type: "future.example.Plain", value: `leaked ${secret} verbatim` },
          {
            type: "google.rpc.ErrorInfo",
            value: "CgM_Pz8SFG1lZGFsbGlvbi5qaW10ZWNoLmlv",
          },
        ],
      },
      undefined,
      [secret],
    );
    const expectedRedactedValue = Buffer.from("[REDACTED]", "utf8").toString(
      "base64",
    );
    expect(redacted.errorInfoDomain).toBe("medallion.jimtech.io");
    expect(redacted.errorInfoReason).toBe("???");
    expect(redacted.details[0]?.value).toBe(expectedRedactedValue);
    expect(redacted.details[1]?.value).toBe(expectedRedactedValue);
    expect(JSON.stringify(redacted.details)).not.toContain(secret);
  });
});
