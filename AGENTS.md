# AGENTS.md

Contributor and standards guide for `medallion-sdk`.

## Scope and Public Surface

`medallion-sdk` is the public, server-side customer SDK (TypeScript, Go, and Python) for `medallion.ingest.v1.MedallionIngestService`, CNCF CloudEvents v1.0 ingestion, and Temporaless durable-execution wiring.

- **Server-side only.** Never embed API keys, bearer tokens, or workspace credentials in browser or mobile applications.
- **Immutable workspace binding.** Every client is bound to one canonical workspace ID (`^ws_[0-9a-hjkmnp-tv-z]{26}$`) at construction. No ingest request body carries a workspace selector.
- **Closed public surface.** Keep private repository names, internal deployment details, retired scope identifiers, and unpublished RPCs completely out of source, docs, tests, artifacts, and commit messages (`scripts/public-surface-check`, `python3 scripts/check_package_artifacts.py`).

## IETF RFC, W3C, and CNCF Standards

1. **RFC 6648 Unprefixed HTTP Headers (Dual-Send Transition)**
   - Dual-send both canonical and legacy header names with identical values across TypeScript, Go, and Python during the overlap window:
     - `Medallion-Workspace-Id` and `X-Medallion-Workspace-Id` whenever workspace scope is sent.
     - `Medallion-Api-Key` and `X-Medallion-Api-Key` whenever API-key authentication is used (mutually exclusive with `Authorization: Bearer <token>`).
     - `Request-Id` and `X-Request-Id` whenever a request correlation ID is sent.
   - Block caller and trace-propagator overrides of both canonical (`Medallion-Api-Key`, `Medallion-Workspace-Id`) and legacy (`X-Medallion-Api-Key`, `X-Medallion-Workspace-Id`) header names.
   - Read response correlation IDs from canonical `Request-Id` first, falling back to `X-Request-Id` (and `X-Correlation-Id`).
   - **Rollout order:** Every receiving server (API, ingestion, workflow-storage, and telemetry endpoints) MUST be deployed with dual-header acceptance before any dual-sending SDK or client release is shipped. Legacy `X-Medallion-*` and `X-Request-Id` headers may be removed from clients only after every live server is confirmed dual-accept.

2. **ConnectRPC v1 Unary JSON**
   - Use exact allowlisted canonical paths for the seven unary RPCs of `medallion.ingest.v1.MedallionIngestService` (`POST`, `Content-Type: application/json`, `Accept: application/json`, `Connect-Protocol-Version: 1`, `Connect-Timeout-Ms`).
   - Send batch idempotency keys as both the `Idempotency-Key` header and the protobuf `request_id` field.
   - Decode structured `google.rpc.ErrorInfo` details without retaining raw error bodies or echoing secrets.

3. **RFC 9110 HTTP Semantics and Transport Safety**
   - Refuse HTTP redirects (`redirect: "error"` / `http.ErrUseLastResponse` / `_RejectRedirectHandler`) so credentials never leak cross-origin.
   - Require HTTPS origins (loopback HTTP allowed only for local development) with no path, credentials, query, or fragment.
   - Bound response reads, enforce caller deadlines/cancellation, and honor `Retry-After` on retry-safe operations only.

4. **CNCF CloudEvents v1.0 and W3C Trace Context**
   - Validate CloudEvents v1.0 envelopes (`specversion: "1.0"`, `id`, `source`, `type`, `time`, optional `subject`, `dataschema`, `traceparent`, and `data`), reject scope spoofing, and enforce secret hygiene before network I/O.
   - Propagate W3C Trace Context (`traceparent`, `tracestate`) via OpenTelemetry without exposing credentials, payloads, or SQL text in span attributes.

## Verification

Run language suites, package artifact verification, and public-surface checks to exit 0:

```bash
pnpm build && pnpm test && pnpm lint
cd go && go test -race ./...
cd python && uv build && uv run --locked python -m unittest discover tests
python3 scripts/check_package_artifacts.py
scripts/public-surface-check
```
