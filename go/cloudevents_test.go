package medallion

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

const testTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

var (
	retiredScopeSnake = strings.Join([]string{"ten", "ant", "id"}, "_")
	retiredScopeCamel = strings.Join([]string{"ten", "ant", "Id"}, "")
	retiredOrgSnake   = strings.Join([]string{"organi", "zation", "id"}, "_")
)

func TestCloudEventsEnsureTableCreatesCanonicalSchema(t *testing.T) {
	var seenPath string
	var seenBody map[string]any
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		seenPath = r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&seenBody); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		w.Header().Set("content-type", "application/json")
		w.Header().Set("x-request-id", "req_ce_table")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"table": map[string]any{
				"name":       "tables/cloudevents_audit",
				"timeColumn": "occurred_at",
			},
		})
	})

	publisher, err := NewCloudEventsPublisher(client.Ingest)
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	table, reqID, err := publisher.EnsureCloudEventsTable(context.Background(), "")
	if err != nil {
		t.Fatalf("ensure table: %v", err)
	}
	if seenPath != createTablePath {
		t.Fatalf("unexpected path %q", seenPath)
	}
	if reqID != "req_ce_table" || table.GetName() != "tables/cloudevents_audit" {
		t.Fatalf("unexpected table response: %v %q", table, reqID)
	}
	wireTable := seenBody["table"].(map[string]any)
	schema := wireTable["schema"].(map[string]any)
	cols := schema["columns"].([]any)
	expected := []string{
		"event_id",
		"specversion",
		"event_type",
		"source",
		"subject",
		"occurred_at",
		"datacontenttype",
		"traceparent",
		"data_json",
	}
	if len(cols) != len(expected) {
		t.Fatalf("expected %d columns, got %d", len(expected), len(cols))
	}
	for i, name := range expected {
		if cols[i].(map[string]any)["name"] != name {
			t.Fatalf("column[%d] = %v, want %q", i, cols[i], name)
		}
	}
}

func TestCloudEventsEnsureTableFallsBackOnAlreadyExists(t *testing.T) {
	calls := 0
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("content-type", "application/json")
		if calls == 1 {
			if r.URL.Path != createTablePath {
				t.Fatalf("expected CreateTable, got %q", r.URL.Path)
			}
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": "already_exists"})
			return
		}
		if r.URL.Path != getTablePath {
			t.Fatalf("expected GetTable, got %q", r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"table": map[string]any{"name": "tables/erp_events"},
		})
	})

	publisher, err := NewCloudEventsPublisher(client.Ingest)
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	table, _, err := publisher.EnsureCloudEventsTable(context.Background(), "erp_events")
	if err != nil {
		t.Fatalf("ensure table fallback: %v", err)
	}
	if calls != 2 || table.GetName() != "tables/erp_events" {
		t.Fatalf("unexpected fallback result: calls=%d name=%q", calls, table.GetName())
	}
}

func TestCloudEventsPublishDeterministicIdempotencyAndRowShape(t *testing.T) {
	var seenBodies []map[string]any
	var seenKeys []string
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != appendRowsPath {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		seenBodies = append(seenBodies, body)
		seenKeys = append(seenKeys, r.Header.Get("Idempotency-Key"))
		w.Header().Set("content-type", "application/json")
		w.Header().Set("x-request-id", "req_ce_pub")
		_ = json.NewEncoder(w).Encode(map[string]any{"acceptedRows": "2"})
	})

	fixedTime := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	publisher, err := NewCloudEventsPublisher(client.Ingest, CloudEventsOptions{
		Now: func() time.Time { return fixedTime },
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}

	eventA := CloudEvent{
		ID:          "evt_001",
		Source:      "urn:acme:erp-odoo",
		Type:        "com.acme.odoo.invoice_paid.v1",
		Subject:     "invoices/inv_100",
		TraceParent: testTraceParent,
		Data:        map[string]any{"invoice_id": "inv_100", "amount": 4200, "note": "task-123"},
	}
	eventB := CloudEvent{
		ID:     "evt_002",
		Source: "https://api.acme.com/billing",
		Type:   "io.jimtech.medallion.orders.created.v1",
		Time:   "2026-12-24T11:30:00Z",
		Data:   map[string]any{"order_id": "ord_200"},
	}

	first, err := publisher.Publish(context.Background(), []CloudEvent{eventA, eventB})
	if err != nil {
		t.Fatalf("publish first: %v", err)
	}
	retry, err := publisher.Publish(context.Background(), []CloudEvent{eventB, eventA})
	if err != nil {
		t.Fatalf("publish retry: %v", err)
	}

	if first.AcceptedRows != 2 || first.TableID != "cloudevents_audit" {
		t.Fatalf("unexpected publish result: %#v", first)
	}
	if first.IdempotencyKey != retry.IdempotencyKey {
		t.Fatalf("expected deterministic key on retry, got %q vs %q", first.IdempotencyKey, retry.IdempotencyKey)
	}
	if seenKeys[0] != first.IdempotencyKey || seenBodies[0]["requestId"] != first.IdempotencyKey {
		t.Fatalf("idempotency key mismatch on wire")
	}

	rows := seenBodies[0]["rows"].([]any)
	row0 := rows[0].(map[string]any)
	if row0["insertId"] != "evt_001" {
		t.Fatalf("unexpected insertId %v", row0["insertId"])
	}
	fields := row0["json"].(map[string]any)
	if fields["event_id"] != "evt_001" ||
		fields["specversion"] != "1.0" ||
		fields["event_type"] != "com.acme.odoo.invoice_paid.v1" ||
		fields["source"] != "urn:acme:erp-odoo" ||
		fields["subject"] != "invoices/inv_100" ||
		fields["traceparent"] != testTraceParent ||
		fields["data_json"] != `{"amount":4200,"invoice_id":"inv_100","note":"task-123"}` {
		t.Fatalf("unexpected row fields: %#v", fields)
	}
}

func TestCloudEventsToJSONProducesStrictEnvelope(t *testing.T) {
	raw, err := ToCloudEventJSON(CloudEvent{
		ID:          "evt_json_1",
		Source:      "urn:acme:erp-odoo",
		Type:        "com.acme.odoo.invoice_paid.v1",
		Subject:     "invoices/42",
		Time:        "2026-12-24T12:00:00Z",
		DataSchema:  "https://schemas.acme.com/invoice-paid/v1.json",
		TraceParent: testTraceParent,
		Extensions:  map[string]any{"partitionkey": "shard-a", "retrycount": 2},
		Data:        map[string]any{"invoice_id": "42", "paid": true},
	})
	if err != nil {
		t.Fatalf("to json: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if parsed["specversion"] != "1.0" || parsed["partitionkey"] != "shard-a" || parsed["traceparent"] != testTraceParent {
		t.Fatalf("unexpected serialized CloudEvent: %#v", parsed)
	}
}

func TestCloudEventsRejectsScopeSpoofingFailClosed(t *testing.T) {
	client, _ := newIngestTestClient(t, func(http.ResponseWriter, *http.Request) {
		t.Fatalf("no network call allowed when scope spoofing is detected")
	})
	publisher, err := NewCloudEventsPublisher(client.Ingest, CloudEventsOptions{
		SecretHygiene: SecretHygieneRedact,
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}

	spoofKeys := []string{
		"workspace_id",
		"workspaceId",
		"medallionworkspaceid",
		retiredScopeSnake,
		retiredScopeCamel,
		retiredOrgSnake,
	}
	for _, key := range spoofKeys {
		_, err := publisher.Publish(context.Background(), []CloudEvent{
			{
				Source:     "urn:acme:erp-odoo",
				Type:       "com.acme.odoo.invoice_paid.v1",
				Extensions: map[string]any{key: testWorkspaceID},
			},
		})
		if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" {
			t.Fatalf("extension key %q: got code %q, want MEDALLION_CLOUDEVENT_SCOPE_SPOOFING", key, sdkErr.Code)
		}

		payload, _ := json.Marshal(map[string]any{
			"specversion": "1.0",
			"source":      "urn:acme:erp-odoo",
			"type":        "com.acme.odoo.invoice_paid.v1",
			key:           testWorkspaceID,
		})
		_, err = ParseCloudEventJSON(payload, CloudEventsOptions{SecretHygiene: SecretHygieneRedact})
		if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" {
			t.Fatalf("top-level key %q: got code %q, want MEDALLION_CLOUDEVENT_SCOPE_SPOOFING", key, sdkErr.Code)
		}
	}
}

func TestCloudEventsSecretHygieneRejectAndRedact(t *testing.T) {
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		rows := body["rows"].([]any)
		dataJSON := rows[0].(map[string]any)["json"].(map[string]any)["data_json"].(string)
		if !strings.Contains(dataJSON, `"[REDACTED]"`) {
			t.Fatalf("expected redacted payload, got %s", dataJSON)
		}
		if strings.Contains(dataJSON, "placeholder-secret") || strings.Contains(dataJSON, "mdl_pat_") {
			t.Fatalf("secret leaked into wire payload: %s", dataJSON)
		}
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"acceptedRows": "1"})
	})

	strictPublisher, err := NewCloudEventsPublisher(client.Ingest)
	if err != nil {
		t.Fatalf("strict publisher: %v", err)
	}

	fakePat := strings.Join([]string{"mdl", "_pat_", "example1234567890abcdef"}, "")
	fakeSvc := strings.Join([]string{"mdl", "_svc_", "example1234567890abcdef"}, "")
	fakeGit := strings.Join([]string{"mdl", "_git_", "example1234567890abcdef"}, "")
	fakeSk := strings.Join([]string{"sk", "-", "example1234567890abcdef"}, "")
	fakeGhp := strings.Join([]string{"ghp", "_", "example", strings.Repeat("0", 29)}, "")
	fakeAws := strings.Join([]string{"AKIA", "EXAMPLE123456789"}, "")
	fakePem := strings.Join([]string{"-----", "BEGIN ", "PRIVATE ", "KEY-----", "\nplaceholder"}, "")
	fakeBearer := strings.Join([]string{"Bearer ", "example-token-placeholder"}, "")

	for _, key := range []string{
		"password", "secret", "api_key", "apiKey", "access_token",
		"refresh_token", "private_key", "authorization", "cookie", "client_secret",
	} {
		_, err := strictPublisher.Publish(context.Background(), []CloudEvent{
			{
				Source: "urn:acme:erp-odoo",
				Type:   "com.acme.odoo.invoice_paid.v1",
				Data:   map[string]any{"nested": map[string]any{key: "placeholder-secret"}},
			},
		})
		if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_SECRET_DETECTED" {
			t.Fatalf("key %q: got %q", key, sdkErr.Code)
		}
	}

	for _, token := range []string{fakePat, fakeSvc, fakeGit, fakeSk, fakeGhp, fakeAws, fakePem, fakeBearer} {
		_, err := strictPublisher.Publish(context.Background(), []CloudEvent{
			{
				Source: "urn:acme:erp-odoo",
				Type:   "com.acme.odoo.invoice_paid.v1",
				Data:   map[string]any{"items": []any{map[string]any{"header": token}}},
			},
		})
		var sdkErr *Error
		if !errors.As(err, &sdkErr) || sdkErr.Code != "MEDALLION_SECRET_DETECTED" {
			t.Fatalf("token %q: expected MEDALLION_SECRET_DETECTED, got %v", token, err)
		}
		if strings.Contains(sdkErr.Message, token) {
			t.Fatalf("error message echoed secret token")
		}
	}

	redactingPublisher, err := NewCloudEventsPublisher(client.Ingest, CloudEventsOptions{
		SecretHygiene: SecretHygieneRedact,
	})
	if err != nil {
		t.Fatalf("redacting publisher: %v", err)
	}
	res, err := redactingPublisher.Publish(context.Background(), []CloudEvent{
		{
			ID:     "evt_redacted_1",
			Source: "urn:acme:erp-odoo",
			Type:   "com.acme.odoo.invoice_paid.v1",
			Data: map[string]any{
				"order_id": "ord_1",
				"api_key":  "placeholder-secret",
				"token":    fakePat,
				"auth":     fakeBearer,
			},
		},
	})
	if err != nil || res.AcceptedRows != 1 {
		t.Fatalf("redacted publish failed: res=%#v err=%v", res, err)
	}
}

func TestCloudEventsSizeAndDepthBounds(t *testing.T) {
	depth8 := map[string]any{
		"a": map[string]any{
			"b": map[string]any{
				"c": map[string]any{
					"d": map[string]any{
						"e": map[string]any{
							"f": map[string]any{
								"g": map[string]any{"leaf": 1},
							},
						},
					},
				},
			},
		},
	}
	if _, err := ValidateCloudEvent(CloudEvent{
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Data:   depth8,
	}); err != nil {
		t.Fatalf("depth 8 should pass: %v", err)
	}

	depth9 := map[string]any{"root": depth8}
	_, err := ValidateCloudEvent(CloudEvent{
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Data:   depth9,
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED" {
		t.Fatalf("depth 9: got %q", sdkErr.Code)
	}

	_, err = ValidateCloudEvent(CloudEvent{
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Data:   map[string]any{"blob": strings.Repeat("x", MaxCloudEventDataBytes)},
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_CLOUDEVENT_TOO_LARGE" {
		t.Fatalf("oversized data: got %q", sdkErr.Code)
	}
}

func TestCloudEventsStrictJSONURIsAndCycles(t *testing.T) {
	// ParseCloudEventJSON must reject trailing JSON tokens.
	_, err := ParseCloudEventJSON([]byte(`{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1"} {"extra":1}`))
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("trailing JSON object: got %q", sdkErr.Code)
	}
	_, err = ParseCloudEventJSON([]byte(`{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1"} trailing`))
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("trailing garbage: got %q", sdkErr.Code)
	}

	// ParseCloudEventJSON must reject explicit null data and top-level secret keys.
	_, err = ParseCloudEventJSON([]byte(`{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1","data":null}`))
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("null data: got %q", sdkErr.Code)
	}
	_, err = ParseCloudEventJSON([]byte(`{"specversion":"1.0","source":"urn:acme:erp-odoo","type":"com.acme.odoo.invoice_paid.v1","api_key":"placeholder"}`))
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_SECRET_DETECTED" {
		t.Fatalf("top-level secret key: got %q", sdkErr.Code)
	}

	// Fail closed on unparseable URIs and embedded credentials.
	_, err = ValidateCloudEvent(CloudEvent{
		Source: "https://api.acme.com/%zz",
		Type:   "com.acme.odoo.invoice_paid.v1",
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("unparseable source URI: got %q", sdkErr.Code)
	}
	_, err = ValidateCloudEvent(CloudEvent{
		Source:     "urn:acme:erp-odoo",
		Type:       "com.acme.odoo.invoice_paid.v1",
		DataSchema: "https://[::1:bad",
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("unparseable dataschema URI: got %q", sdkErr.Code)
	}
	_, err = ValidateCloudEvent(CloudEvent{
		Source: strings.Join([]string{"https://user", ":", "placeholder@api.acme.com"}, ""),
		Type:   "com.acme.odoo.invoice_paid.v1",
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_SECRET_DETECTED" {
		t.Fatalf("userinfo in source URI: got %q", sdkErr.Code)
	}

	// Cyclic maps and slices fail with MEDALLION_INVALID_CLOUDEVENT, while DAG reuse passes.
	cyclicMap := map[string]any{}
	cyclicMap["self"] = cyclicMap
	_, err = ValidateCloudEvent(CloudEvent{
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Data:   cyclicMap,
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("cyclic map: got %q, want MEDALLION_INVALID_CLOUDEVENT", sdkErr.Code)
	}

	cyclicSlice := make([]any, 1)
	cyclicSlice[0] = cyclicSlice
	_, err = ValidateCloudEvent(CloudEvent{
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Data:   map[string]any{"loop": cyclicSlice},
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_CLOUDEVENT" {
		t.Fatalf("cyclic slice: got %q, want MEDALLION_INVALID_CLOUDEVENT", sdkErr.Code)
	}

	shared := map[string]any{"x": 1}
	if _, err := ValidateCloudEvent(CloudEvent{
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Data:   map[string]any{"a": shared, "b": shared},
	}); err != nil {
		t.Fatalf("shared non-cyclic map should pass: %v", err)
	}

	// Canonical JSON must not HTML-escape <, >, &.
	raw, err := ToCloudEventJSON(CloudEvent{
		ID:     "evt_html_1",
		Source: "urn:acme:erp-odoo",
		Type:   "com.acme.odoo.invoice_paid.v1",
		Time:   "2026-12-24T12:00:00Z",
		Data:   map[string]any{"expr": "a < b & c > d"},
	})
	if err != nil {
		t.Fatalf("to json html: %v", err)
	}
	if !strings.Contains(string(raw), `"expr":"a < b & c > d"`) {
		t.Fatalf("expected unescaped HTML characters in CloudEvent JSON, got %s", string(raw))
	}
}
