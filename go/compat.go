package medallion

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	ingestv1 "github.com/jim-technologies/medallion-sdk/go/gen/medallion/ingest/v1"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	DefaultTrackNamespace    = "io.jimtech.medallion"
	DefaultTrackSource       = "urn:jimtech:medallion-sdk"
	defaultCompatPollDelay   = 200 * time.Millisecond
	maxCompatPollDelay       = 2 * time.Second
	maxCompatQueryPolls      = 1000
	maxCompatResultPages     = 10000
	maxNormalizedEventLength = 128
)

var trackNamespacePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*(?:\.[a-z0-9][a-z0-9-]*)*$`)

// BigQueryInsertAllOptions configures one BigQuery-style insertAll call.
type BigQueryInsertAllOptions struct {
	InsertIDs       []string
	IdempotencyKey  string
	SkipInvalidRows bool
}

// BigQueryInsertAllResult reports the outcome of one insertAll batch.
type BigQueryInsertAllResult struct {
	RequestID      string
	IdempotencyKey string
	AcceptedRows   int64
	InsertErrors   []*ingestv1.RowError
}

// BigQueryQueryOptions configures one BigQuery-style query call.
type BigQueryQueryOptions struct {
	ServerTimeoutMs int64
	DryRun          bool
	PageSize        int32
	// PollInterval overrides the initial wait between RUNNING query polls.
	// Defaults to 200 ms doubling up to 2 s.
	PollInterval time.Duration
}

// BigQueryQueryResult carries all materialized rows from a succeeded query.
type BigQueryQueryResult struct {
	RequestID string
	QueryName string
	Columns   []*ingestv1.ColumnSchema
	Rows      []map[string]any
	TotalRows int64
	DryRun    bool
}

// BigQueryCompatAdapter translates BigQuery-style insertAll and query calls
// directly onto canonical medallion.ingest.v1 RPCs.
type BigQueryCompatAdapter struct {
	ingest *IngestClient
}

// NewBigQueryCompatAdapter constructs a BigQueryCompatAdapter over an IngestClient.
func NewBigQueryCompatAdapter(ingest *IngestClient) (*BigQueryCompatAdapter, error) {
	if ingest == nil {
		return nil, invalidOptions("ingest client is required")
	}
	return &BigQueryCompatAdapter{ingest: ingest}, nil
}

// InsertAll maps a BigQuery-style insertAll call to ingest.AppendRows with a
// deterministic batch idempotency key.
func (a *BigQueryCompatAdapter) InsertAll(ctx context.Context, tableID string, rows []map[string]any, opts ...BigQueryInsertAllOptions) (*BigQueryInsertAllResult, error) {
	if len(rows) == 0 || len(rows) > maxCloudEventsBatchRows {
		return nil, &Error{
			Code:    "MEDALLION_INVALID_BATCH_SIZE",
			Message: fmt.Sprintf("insertAll requires between 1 and %d rows", maxCloudEventsBatchRows),
		}
	}
	bare, err := bareIngestTableID(tableID)
	if err != nil {
		return nil, err
	}

	var insertOpts BigQueryInsertAllOptions
	if len(opts) > 0 {
		insertOpts = opts[0]
	}
	if insertOpts.InsertIDs != nil && len(insertOpts.InsertIDs) != len(rows) {
		return nil, &Error{
			Code:    "MEDALLION_INVALID_ROW",
			Message: "insertAll InsertIDs must align one-to-one with rows",
		}
	}

	wireRows := make([]*ingestv1.Row, len(rows))
	canonicalRows := make([]string, len(rows))
	for index, row := range rows {
		if row == nil {
			return nil, &Error{
				Code:    "MEDALLION_INVALID_ROW",
				Message: fmt.Sprintf("insertAll rows[%d] must be a non-nil JSON object", index),
			}
		}
		raw, marshalErr := marshalCanonicalJSON(row)
		if marshalErr != nil {
			return nil, &Error{
				Code:    "MEDALLION_INVALID_ROW",
				Message: fmt.Sprintf("insertAll rows[%d] must be JSON serializable", index),
			}
		}
		canonicalRows[index] = string(raw)
		var normalized map[string]any
		if unmarshalErr := json.Unmarshal(raw, &normalized); unmarshalErr != nil {
			return nil, &Error{
				Code:    "MEDALLION_INVALID_ROW",
				Message: fmt.Sprintf("insertAll rows[%d] must be a JSON object", index),
			}
		}
		fields, structErr := structpb.NewStruct(normalized)
		if structErr != nil {
			return nil, &Error{
				Code:    "MEDALLION_INVALID_ROW",
				Message: fmt.Sprintf("insertAll rows[%d] must contain JSON-compatible values", index),
			}
		}
		wire := &ingestv1.Row{Json: fields}
		if len(insertOpts.InsertIDs) > 0 {
			wire.InsertId = insertOpts.InsertIDs[index]
		}
		wireRows[index] = wire
	}

	key := insertOpts.IdempotencyKey
	if key == "" {
		key, err = deriveInsertAllKey(bare, canonicalRows, insertOpts.InsertIDs)
		if err != nil {
			return nil, err
		}
	}

	appendCtx := WithIngestIdempotencyKey(ctx, key)
	resp, reqID, err := a.ingest.AppendRows(appendCtx, &ingestv1.AppendRowsRequest{
		Table:           "tables/" + bare,
		Rows:            wireRows,
		SkipInvalidRows: insertOpts.SkipInvalidRows,
	})
	if err != nil {
		return nil, err
	}
	return &BigQueryInsertAllResult{
		RequestID:      reqID,
		IdempotencyKey: key,
		AcceptedRows:   resp.GetAcceptedRows(),
		InsertErrors:   resp.GetRowErrors(),
	}, nil
}

// Query maps a BigQuery-style query call to ingest.RunQuery plus transparent
// polling and pagination via ingest.GetQueryResults.
func (a *BigQueryCompatAdapter) Query(ctx context.Context, sql string, opts ...BigQueryQueryOptions) (*BigQueryQueryResult, error) {
	var queryOpts BigQueryQueryOptions
	if len(opts) > 0 {
		queryOpts = opts[0]
	}

	initial, reqID, err := a.ingest.RunQuery(ctx, &ingestv1.RunQueryRequest{
		Query:     sql,
		TimeoutMs: queryOpts.ServerTimeoutMs,
		DryRun:    queryOpts.DryRun,
		PageSize:  queryOpts.PageSize,
	})
	if err != nil {
		return nil, err
	}

	queryName := initial.GetName()
	state := initial.GetState()
	columns := initial.GetSchema().GetColumns()
	pageRows := initial.GetRows()
	nextPageToken := initial.GetNextPageToken()
	totalRows := initial.GetTotalRows()
	queryErr := initial.GetError()

	delay := queryOpts.PollInterval
	if delay == 0 {
		delay = defaultCompatPollDelay
	}
	polls := 0
	for state == "RUNNING" {
		polls++
		if polls > maxCompatQueryPolls {
			return nil, &Error{
				Code:      "MEDALLION_QUERY_POLL_LIMIT",
				RequestID: reqID,
				Message:   fmt.Sprintf("Medallion query polling exceeded %d attempts without completing", maxCompatQueryPolls),
			}
		}
		if queryName == "" {
			return nil, &Error{
				Code:      "MEDALLION_INVALID_INGEST_RESPONSE",
				RequestID: reqID,
				Message:   "Medallion returned a running query without a resource name to poll",
			}
		}
		if delay > 0 {
			if waitErr := waitForRetry(ctx, delay); waitErr != nil {
				return nil, classifyTransportError(waitErr)
			}
			delay = min(delay*2, maxCompatPollDelay)
		}
		pollResp, pollReqID, pollErr := a.ingest.GetQueryResults(ctx, &ingestv1.GetQueryResultsRequest{
			Name:     queryName,
			PageSize: queryOpts.PageSize,
		})
		if pollErr != nil {
			return nil, pollErr
		}
		reqID = pollReqID
		state = pollResp.GetState()
		columns = pollResp.GetSchema().GetColumns()
		pageRows = pollResp.GetRows()
		nextPageToken = pollResp.GetNextPageToken()
		totalRows = pollResp.GetTotalRows()
		queryErr = pollResp.GetError()
	}

	if err := requireCompatQuerySucceeded(state, queryErr, reqID); err != nil {
		return nil, err
	}

	allRows := make([]map[string]any, 0, len(pageRows))
	seenTokens := map[string]struct{}{}
	pages := 0
	for {
		pages++
		if pages > maxCompatResultPages {
			return nil, &Error{
				Code:    "MEDALLION_PAGINATION_LIMIT",
				Message: fmt.Sprintf("Medallion iteration exceeded %d pages", maxCompatResultPages),
			}
		}
		for _, item := range pageRows {
			allRows = append(allRows, item.AsMap())
		}
		if nextPageToken == "" {
			break
		}
		if queryName == "" {
			return nil, &Error{
				Code:      "MEDALLION_INVALID_INGEST_RESPONSE",
				RequestID: reqID,
				Message:   "Medallion returned a continuation token without a query resource name",
			}
		}
		if _, seen := seenTokens[nextPageToken]; seen {
			return nil, &Error{
				Code:    "MEDALLION_REPEATED_CURSOR",
				Message: "Medallion returned a repeated non-empty continuation token",
			}
		}
		seenTokens[nextPageToken] = struct{}{}
		nextResp, nextReqID, nextErr := a.ingest.GetQueryResults(ctx, &ingestv1.GetQueryResultsRequest{
			Name:      queryName,
			PageToken: nextPageToken,
			PageSize:  queryOpts.PageSize,
		})
		if nextErr != nil {
			return nil, nextErr
		}
		reqID = nextReqID
		if err := requireCompatQuerySucceeded(nextResp.GetState(), nextResp.GetError(), reqID); err != nil {
			return nil, err
		}
		pageRows = nextResp.GetRows()
		nextPageToken = nextResp.GetNextPageToken()
	}

	return &BigQueryQueryResult{
		RequestID: reqID,
		QueryName: queryName,
		Columns:   columns,
		Rows:      allRows,
		TotalRows: totalRows,
		DryRun:    queryOpts.DryRun,
	}, nil
}

// TrackCompatOptions configures TrackCompatAdapter.
type TrackCompatOptions struct {
	Namespace string
	Source    string
	TableName string
}

// TrackEventInput mirrors a Segment-style track call.
type TrackEventInput struct {
	Event       string
	UserID      string
	AnonymousID string
	Properties  map[string]any
	MessageID   string
	Timestamp   string
	TraceParent string
	Extensions  map[string]any
}

// IdentifyEventInput mirrors a Segment-style identify call.
type IdentifyEventInput struct {
	UserID      string
	Traits      map[string]any
	MessageID   string
	Timestamp   string
	TraceParent string
	Extensions  map[string]any
}

// TrackCompatAdapter translates Segment-style track and identify calls into
// CNCF CloudEvents v1.0 published via CloudEventsPublisher.
type TrackCompatAdapter struct {
	publisher *CloudEventsPublisher
	namespace string
	source    string
	tableName string
}

// NewTrackCompatAdapter constructs a TrackCompatAdapter delegating to publisher.
func NewTrackCompatAdapter(publisher *CloudEventsPublisher, opts ...TrackCompatOptions) (*TrackCompatAdapter, error) {
	if publisher == nil {
		return nil, invalidOptions("CloudEventsPublisher is required")
	}
	namespace := DefaultTrackNamespace
	source := DefaultTrackSource
	tableName := ""
	if len(opts) > 0 {
		if opts[0].Namespace != "" {
			namespace = opts[0].Namespace
		}
		if opts[0].Source != "" {
			source = opts[0].Source
		}
		tableName = opts[0].TableName
	}
	if !trackNamespacePattern.MatchString(namespace) {
		return nil, invalidOptions("TrackCompatAdapter namespace must be a lowercase reverse-DNS prefix")
	}
	return &TrackCompatAdapter{
		publisher: publisher,
		namespace: namespace,
		source:    source,
		tableName: tableName,
	}, nil
}

// Track translates a Segment-style track call into a CNCF CloudEvent v1.0
// (<namespace>.track.<normalized_event>.v1) and publishes via CloudEventsPublisher.
func (a *TrackCompatAdapter) Track(ctx context.Context, input TrackEventInput, opts ...CloudEventsPublishOptions) (*CloudEventsPublishResult, error) {
	normalized, err := NormalizeTrackEventName(input.Event)
	if err != nil {
		return nil, err
	}
	subject := firstNonBlank(input.UserID, input.AnonymousID)
	if subject == "" {
		return nil, invalidCloudEvent("track requires a non-empty UserID or AnonymousID")
	}
	data := input.Properties
	if data == nil {
		data = map[string]any{}
	}
	publishOpts := resolveTrackPublishOptions(a.tableName, opts...)
	return a.publisher.Publish(ctx, []CloudEvent{
		{
			SpecVersion: CloudEventsSpecVersion,
			ID:          input.MessageID,
			Source:      a.source,
			Type:        fmt.Sprintf("%s.track.%s.v1", a.namespace, normalized),
			Subject:     subject,
			Time:        input.Timestamp,
			TraceParent: input.TraceParent,
			Data:        data,
			Extensions:  input.Extensions,
		},
	}, publishOpts)
}

// Identify translates a Segment-style identify call into a CNCF CloudEvent v1.0
// (<namespace>.identify.v1) and publishes via CloudEventsPublisher.
func (a *TrackCompatAdapter) Identify(ctx context.Context, input IdentifyEventInput, opts ...CloudEventsPublishOptions) (*CloudEventsPublishResult, error) {
	subject := strings.TrimSpace(input.UserID)
	if subject == "" {
		return nil, invalidCloudEvent("identify requires a non-empty UserID")
	}
	data := input.Traits
	if data == nil {
		data = map[string]any{}
	}
	publishOpts := resolveTrackPublishOptions(a.tableName, opts...)
	return a.publisher.Publish(ctx, []CloudEvent{
		{
			SpecVersion: CloudEventsSpecVersion,
			ID:          input.MessageID,
			Source:      a.source,
			Type:        fmt.Sprintf("%s.identify.v1", a.namespace),
			Subject:     subject,
			Time:        input.Timestamp,
			TraceParent: input.TraceParent,
			Data:        data,
			Extensions:  input.Extensions,
		},
	}, publishOpts)
}

// NormalizeTrackEventName converts an analytics event label into a lowercase
// snake_case segment suitable for a CloudEvents reverse-DNS type.
func NormalizeTrackEventName(event string) (string, error) {
	trimmed := strings.TrimSpace(event)
	var b strings.Builder
	b.Grow(len(trimmed) + 4)
	var prev rune
	lastUnderscore := true
	for index, r := range trimmed {
		if unicode.IsUpper(r) && index > 0 && (unicode.IsLower(prev) || unicode.IsDigit(prev)) && !lastUnderscore {
			b.WriteByte('_')
		}
		lower := unicode.ToLower(r)
		if (lower >= 'a' && lower <= 'z') || (lower >= '0' && lower <= '9') {
			b.WriteRune(lower)
			lastUnderscore = false
		} else if !lastUnderscore {
			b.WriteByte('_')
			lastUnderscore = true
		}
		prev = r
	}
	normalized := strings.Trim(b.String(), "_")
	if normalized == "" || len(normalized) > maxNormalizedEventLength {
		return "", invalidCloudEvent("track event must normalize to a non-empty lowercase identifier")
	}
	return normalized, nil
}

func resolveTrackPublishOptions(defaultTable string, opts ...CloudEventsPublishOptions) CloudEventsPublishOptions {
	var merged CloudEventsPublishOptions
	if len(opts) > 0 {
		merged = opts[0]
	}
	if merged.TableName == "" {
		merged.TableName = defaultTable
	}
	return merged
}

func deriveInsertAllKey(bareTableID string, canonicalRows []string, insertIDs []string) (string, error) {
	if len(insertIDs) == len(canonicalRows) {
		allNonEmpty := true
		for _, id := range insertIDs {
			if id == "" {
				allNonEmpty = false
				break
			}
		}
		if allNonEmpty {
			parts := make([]IDInput, 0, len(insertIDs)+1)
			parts = append(parts, bareTableID)
			for _, id := range insertIDs {
				parts = append(parts, id)
			}
			return StableIdempotencyKey("bq-insertall", parts...)
		}
	}
	hasher := sha256.New()
	_, _ = hasher.Write([]byte(bareTableID))
	for index, row := range canonicalRows {
		_, _ = hasher.Write([]byte{0x1e})
		if index < len(insertIDs) {
			_, _ = hasher.Write([]byte(insertIDs[index]))
		}
		_, _ = hasher.Write([]byte{0x1f})
		_, _ = hasher.Write([]byte(row))
	}
	return StableIdempotencyKey("bq-insertall", bareTableID, hex.EncodeToString(hasher.Sum(nil)))
}

func requireCompatQuerySucceeded(state string, rpcErr *ingestv1.RpcStatus, requestID string) error {
	if state == "SUCCEEDED" {
		return nil
	}
	if state == "FAILED" {
		message := rpcErr.GetMessage()
		if message == "" {
			message = "Medallion reported the query as failed"
		}
		return &Error{
			Code:      "MEDALLION_QUERY_FAILED",
			RequestID: requestID,
			Message:   message,
		}
	}
	return &Error{
		Code:      "MEDALLION_INVALID_INGEST_RESPONSE",
		RequestID: requestID,
		Message:   "Medallion reported a settled query as still running",
	}
}
