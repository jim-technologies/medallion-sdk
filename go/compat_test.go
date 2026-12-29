package medallion

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func TestBigQueryCompatInsertAllAndDeterministicRetry(t *testing.T) {
	var seenKeys []string
	var seenBody map[string]any
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != appendRowsPath {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		seenKeys = append(seenKeys, r.Header.Get("Idempotency-Key"))
		_ = json.NewDecoder(r.Body).Decode(&seenBody)
		w.Header().Set("content-type", "application/json")
		w.Header().Set("x-request-id", "req_bq_go")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"acceptedRows": "1",
			"rowErrors": []any{
				map[string]any{
					"index": "1",
					"error": map[string]any{"code": 3, "message": "bad row"},
				},
			},
		})
	})

	adapter, err := NewBigQueryCompatAdapter(client.Ingest)
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	rows := []map[string]any{
		{"order_id": "ord_1", "tags": []string{"vip"}},
		{"order_id": "ord_2", "tags": []string{"std"}},
	}
	opts := BigQueryInsertAllOptions{
		InsertIDs:       []string{"ins-1", "ins-2"},
		SkipInvalidRows: true,
	}
	first, err := adapter.InsertAll(context.Background(), "orders", rows, opts)
	if err != nil {
		t.Fatalf("insertAll first: %v", err)
	}
	replay, err := adapter.InsertAll(context.Background(), "orders", rows, opts)
	if err != nil {
		t.Fatalf("insertAll replay: %v", err)
	}

	if first.AcceptedRows != 1 || len(first.InsertErrors) != 1 || first.RequestID != "req_bq_go" {
		t.Fatalf("unexpected result: %#v", first)
	}
	if first.IdempotencyKey != replay.IdempotencyKey || seenKeys[0] != first.IdempotencyKey {
		t.Fatalf("expected deterministic key, got %q vs %q", first.IdempotencyKey, replay.IdempotencyKey)
	}
	if seenBody["table"] != "tables/orders" || seenBody["skipInvalidRows"] != true {
		t.Fatalf("unexpected wire body: %#v", seenBody)
	}

	// HTML characters (<, >, &) must produce the exact cross-language idempotency key.
	htmlRes, err := adapter.InsertAll(context.Background(), "orders", []map[string]any{
		{"expr": "a < b & c > d"},
	})
	if err != nil {
		t.Fatalf("insertAll html chars: %v", err)
	}
	const wantCrossLangKey = "bq-insertall:792d434c-f56f-55c1-bb6b-0ffddd45c7ee"
	if htmlRes.IdempotencyKey != wantCrossLangKey {
		t.Fatalf("html idempotency key = %q, want %q", htmlRes.IdempotencyKey, wantCrossLangKey)
	}

	// Non-nil empty InsertIDs slice must fail alignment validation.
	_, err = adapter.InsertAll(context.Background(), "orders", []map[string]any{{"a": 1}}, BigQueryInsertAllOptions{
		InsertIDs: []string{},
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_INVALID_ROW" {
		t.Fatalf("empty InsertIDs: got %q, want MEDALLION_INVALID_ROW", sdkErr.Code)
	}
}

func TestBigQueryCompatQueryPollsAndPaginates(t *testing.T) {
	call := 0
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		call++
		w.Header().Set("content-type", "application/json")
		switch call {
		case 1:
			if r.URL.Path != runQueryPath {
				t.Fatalf("call 1 path = %q", r.URL.Path)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":  testQueryName,
				"state": "RUNNING",
			})
		case 2:
			if r.URL.Path != getQueryResultsPath {
				t.Fatalf("call 2 path = %q", r.URL.Path)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":          testQueryName,
				"state":         "SUCCEEDED",
				"schema":        map[string]any{"columns": []any{map[string]any{"name": "id", "type": "STRING"}}},
				"rows":          []any{map[string]any{"id": "ord_1"}, map[string]any{"id": "ord_2"}},
				"nextPageToken": "page_2",
				"totalRows":     "3",
			})
		case 3:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["pageToken"] != "page_2" {
				t.Fatalf("expected page_2, got %v", body["pageToken"])
			}
			w.Header().Set("x-request-id", "req_q_done")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":      testQueryName,
				"state":     "SUCCEEDED",
				"rows":      []any{map[string]any{"id": "ord_3"}},
				"totalRows": "3",
			})
		default:
			t.Fatalf("unexpected extra call %d", call)
		}
	})

	adapter, err := NewBigQueryCompatAdapter(client.Ingest)
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	res, err := adapter.Query(context.Background(), "SELECT id FROM orders ORDER BY id", BigQueryQueryOptions{
		ServerTimeoutMs: 5000,
		PageSize:        2,
		PollInterval:    time.Millisecond,
	})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if call != 3 || res.TotalRows != 3 || len(res.Rows) != 3 || res.RequestID != "req_q_done" {
		t.Fatalf("unexpected query result: calls=%d res=%#v", call, res)
	}
	if res.Rows[0]["id"] != "ord_1" || res.Rows[2]["id"] != "ord_3" {
		t.Fatalf("unexpected rows: %#v", res.Rows)
	}
}

func TestTrackCompatAdapterDelegatesToCloudEventsWithGuardrails(t *testing.T) {
	var captured []map[string]any
	client, _ := newIngestTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		captured = append(captured, body)
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"acceptedRows": "1"})
	})

	fixedTime := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	publisher, err := NewCloudEventsPublisher(client.Ingest, CloudEventsOptions{
		Now: func() time.Time { return fixedTime },
	})
	if err != nil {
		t.Fatalf("new publisher: %v", err)
	}
	tracker, err := NewTrackCompatAdapter(publisher, TrackCompatOptions{
		Namespace: "com.acme.shop",
		Source:    "urn:acme:storefront",
	})
	if err != nil {
		t.Fatalf("new tracker: %v", err)
	}

	tracked, err := tracker.Track(context.Background(), TrackEventInput{
		Event:      "Order Completed",
		UserID:     "usr_42",
		MessageID:  "msg_track_1",
		Timestamp:  "2026-12-24T14:55:00Z",
		Properties: map[string]any{"order_id": "ord_9", "total": 99},
	})
	if err != nil || tracked.AcceptedRows != 1 {
		t.Fatalf("track failed: res=%#v err=%v", tracked, err)
	}

	identified, err := tracker.Identify(context.Background(), IdentifyEventInput{
		UserID:    "usr_42",
		MessageID: "msg_ident_1",
		Traits:    map[string]any{"plan": "pro"},
	})
	if err != nil || identified.AcceptedRows != 1 {
		t.Fatalf("identify failed: res=%#v err=%v", identified, err)
	}

	trackFields := captured[0]["rows"].([]any)[0].(map[string]any)["json"].(map[string]any)
	if trackFields["event_type"] != "com.acme.shop.track.order_completed.v1" ||
		trackFields["subject"] != "usr_42" ||
		trackFields["event_id"] != "msg_track_1" ||
		trackFields["source"] != "urn:acme:storefront" ||
		trackFields["data_json"] != `{"order_id":"ord_9","total":99}` {
		t.Fatalf("unexpected track row: %#v", trackFields)
	}

	identFields := captured[1]["rows"].([]any)[0].(map[string]any)["json"].(map[string]any)
	if identFields["event_type"] != "com.acme.shop.identify.v1" ||
		identFields["subject"] != "usr_42" ||
		identFields["data_json"] != `{"plan":"pro"}` {
		t.Fatalf("unexpected identify row: %#v", identFields)
	}

	_, err = tracker.Track(context.Background(), TrackEventInput{
		Event:      "CheckoutStarted",
		UserID:     "usr_1",
		Properties: map[string]any{"api_key": "placeholder-key"},
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_SECRET_DETECTED" {
		t.Fatalf("expected secret detection, got %q", sdkErr.Code)
	}

	_, err = tracker.Identify(context.Background(), IdentifyEventInput{
		UserID:     "usr_1",
		Extensions: map[string]any{retiredScopeSnake: testWorkspaceID},
	})
	if sdkErr := asSDKError(t, err); sdkErr.Code != "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING" {
		t.Fatalf("expected scope spoofing rejection, got %q", sdkErr.Code)
	}

	if len(captured) != 2 {
		t.Fatalf("rejected calls must not hit network, got %d requests", len(captured))
	}

	normalized, err := NormalizeTrackEventName("InvoicePaid v2!")
	if err != nil || normalized != "invoice_paid_v2" {
		t.Fatalf("unexpected normalized event: %q %v", normalized, err)
	}
	if DefaultTrackSource != "urn:jimtech:medallion-sdk" {
		t.Fatalf("DefaultTrackSource = %q, want urn:jimtech:medallion-sdk", DefaultTrackSource)
	}

	defaultTracker, err := NewTrackCompatAdapter(publisher)
	if err != nil {
		t.Fatalf("default tracker: %v", err)
	}
	if _, err := defaultTracker.Identify(context.Background(), IdentifyEventInput{
		UserID:    "usr_default",
		MessageID: "msg_def_1",
	}); err != nil {
		t.Fatalf("default identify: %v", err)
	}
	defFields := captured[2]["rows"].([]any)[0].(map[string]any)["json"].(map[string]any)
	if defFields["source"] != "urn:jimtech:medallion-sdk" {
		t.Fatalf("default source = %v, want urn:jimtech:medallion-sdk", defFields["source"])
	}
}
