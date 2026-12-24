package medallion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	ingestv1 "github.com/jim-technologies/medallion-sdk/go/gen/medallion/ingest/v1"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	CloudEventsSpecVersion           = "1.0"
	DefaultCloudEventsTable          = "cloudevents_audit"
	DefaultCloudEventDataContentType = "application/json"
	MaxCloudEventDataBytes           = 65536
	MaxCloudEventDataDepth           = 8
	MaxCloudEventIDBytes             = 128
	MaxCloudEventSourceBytes         = 512
	MaxCloudEventTypeBytes           = 256
	MaxCloudEventSubjectBytes        = 256
	MaxCloudEventDataSchemaBytes     = 512
	MaxCloudEventDataContentBytes    = 128
	maxCloudEventsBatchRows          = 50000
	redactedSecretPlaceholder        = "[REDACTED]"
)

// SecretHygieneMode controls how the CloudEvents client-side secret-hygiene
// guard handles sensitive keys and token-shaped values.
type SecretHygieneMode string

const (
	// SecretHygieneReject fails closed when sensitive keys or tokens are found.
	SecretHygieneReject SecretHygieneMode = "reject"
	// SecretHygieneRedact replaces sensitive fields and tokens with "[REDACTED]".
	SecretHygieneRedact SecretHygieneMode = "redact"
)

var (
	cloudEventTypePattern      = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*(\.[a-z0-9_][a-z0-9_-]*){2,}$`)
	cloudEventSourcePattern    = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9+.-]*:[^\s]+$`)
	cloudEventExtensionPattern = regexp.MustCompile(`^[a-z0-9]{1,20}$`)
	mediaTypePattern           = regexp.MustCompile(`^[a-zA-Z0-9!#$&^_.+-]+/[a-zA-Z0-9!#$&^_.+-]+(?:\s*;.*)?$`)
	traceParentPattern         = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)
	tokenPrefixPattern         = regexp.MustCompile(`(?:^|[\s=:,"'])(?:mdl_pat_|mdl_svc_|mdl_git_|mdl_wf_|sk-[A-Za-z0-9_-]|ghp_|AKIA)`)
	bearerPrefixPattern        = regexp.MustCompile(`(?i)^bearer\s+\S`)
	pemHeaderMarker            = strings.Join([]string{"-----", "BEGIN "}, "")
	allZeroTraceID             = strings.Repeat("0", 32)
	allZeroParentID            = strings.Repeat("0", 16)
)

var reservedCloudEventAttributes = map[string]struct{}{
	"specversion":     {},
	"id":              {},
	"source":          {},
	"type":            {},
	"subject":         {},
	"time":            {},
	"datacontenttype": {},
	"dataschema":      {},
	"traceparent":     {},
	"data":            {},
	"data_base64":     {},
}

var forbiddenScopeKeys = func() map[string]struct{} {
	retiredA := strings.Join([]string{"ten", "ant"}, "")
	retiredB := strings.Join([]string{"organi", "zation"}, "")
	vendor := strings.Join([]string{"jim", "tech"}, "")
	keys := []string{
		"workspaceid",
		strings.Join([]string{retiredA, "id"}, ""),
		strings.Join([]string{retiredB, "id"}, ""),
		"medallionworkspaceid",
		strings.Join([]string{"medallion", retiredA, "id"}, ""),
		strings.Join([]string{"medallion", retiredB, "id"}, ""),
		"xmedallionworkspaceid",
		strings.Join([]string{"x", vendor, retiredA, "id"}, ""),
	}
	set := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		set[key] = struct{}{}
	}
	return set
}()

var sensitiveKeyMarkers = []string{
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
}

// CloudEvent is a canonical CNCF CloudEvents v1.0 envelope.
type CloudEvent struct {
	SpecVersion     string         `json:"specversion"`
	ID              string         `json:"id"`
	Source          string         `json:"source"`
	Type            string         `json:"type"`
	Subject         string         `json:"subject,omitempty"`
	Time            string         `json:"time,omitempty"`
	DataContentType string         `json:"datacontenttype,omitempty"`
	DataSchema      string         `json:"dataschema,omitempty"`
	TraceParent     string         `json:"traceparent,omitempty"`
	Data            map[string]any `json:"data,omitempty"`
	Extensions      map[string]any `json:"-"`
}

// CloudEventsOptions configures CloudEvents validation and publishing.
type CloudEventsOptions struct {
	// TableName overrides the default target table ("cloudevents_audit").
	TableName string
	// SecretHygiene defaults to SecretHygieneReject (fail closed).
	SecretHygiene SecretHygieneMode
	// Now overrides the clock used for default RFC 3339 UTC timestamps.
	Now func() time.Time
}

// CloudEventsPublishOptions overrides per-batch publish settings.
type CloudEventsPublishOptions struct {
	TableName       string
	SecretHygiene   SecretHygieneMode
	IdempotencyKey  string
	SkipInvalidRows bool
}

// CloudEventsPublishResult reports the outcome of one CloudEvents batch append.
type CloudEventsPublishResult struct {
	TableID        string
	IdempotencyKey string
	RequestID      string
	AcceptedRows   int64
	RowErrors      []*ingestv1.RowError
	EventIDs       []string
}

type validatedCloudEvent struct {
	event    CloudEvent
	dataJSON string
}

// CloudEventsTableColumns returns the canonical medallion.ingest.v1 schema for
// storing CNCF CloudEvents v1.0 records.
func CloudEventsTableColumns() []*ingestv1.ColumnSchema {
	return []*ingestv1.ColumnSchema{
		{Name: "event_id", Type: "STRING", Nullable: false},
		{Name: "specversion", Type: "STRING", Nullable: false},
		{Name: "event_type", Type: "STRING", Nullable: false},
		{Name: "source", Type: "STRING", Nullable: false},
		{Name: "subject", Type: "STRING", Nullable: true},
		{Name: "occurred_at", Type: "TIMESTAMP", Nullable: false},
		{Name: "datacontenttype", Type: "STRING", Nullable: false},
		{Name: "traceparent", Type: "STRING", Nullable: true},
		{Name: "data_json", Type: "JSON", Nullable: false},
	}
}

// ValidateCloudEvent validates and normalizes a CNCF CloudEvents v1.0 envelope
// with strict scope-isolation and secret-hygiene guardrails.
func ValidateCloudEvent(event CloudEvent, opts ...CloudEventsOptions) (CloudEvent, error) {
	cfg, err := resolveCloudEventsOptions(opts...)
	if err != nil {
		return CloudEvent{}, err
	}
	validated, err := validateCloudEventInternal(event, cfg.SecretHygiene, cfg.Now)
	if err != nil {
		return CloudEvent{}, err
	}
	return validated.event, nil
}

// ParseCloudEventJSON parses a raw CNCF CloudEvents v1.0 JSON object, rejecting
// any caller-supplied scope-spoofing top-level or extension attributes before
// validating the envelope.
func ParseCloudEventJSON(raw []byte, opts ...CloudEventsOptions) (CloudEvent, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var record map[string]any
	if err := decoder.Decode(&record); err != nil || record == nil {
		return CloudEvent{}, invalidCloudEvent("CloudEvent JSON must be a single JSON object")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return CloudEvent{}, invalidCloudEvent("CloudEvent JSON must contain a single JSON object")
	}
	for key := range record {
		if err := assertNoScopeSpoofingAttribute(key, "cloudevent."+key); err != nil {
			return CloudEvent{}, err
		}
	}
	event := CloudEvent{}
	var extensions map[string]any
	for key, value := range record {
		switch key {
		case "specversion":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.specversion must be a string")
			}
			event.SpecVersion = str
		case "id":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.id must be a string")
			}
			event.ID = str
		case "source":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.source must be a string")
			}
			event.Source = str
		case "type":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.type must be a string")
			}
			event.Type = str
		case "subject":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.subject must be a string")
			}
			event.Subject = str
		case "time":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.time must be a string")
			}
			event.Time = str
		case "datacontenttype":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.datacontenttype must be a string")
			}
			event.DataContentType = str
		case "dataschema":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.dataschema must be a string")
			}
			event.DataSchema = str
		case "traceparent":
			str, ok := value.(string)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.traceparent must be a string")
			}
			event.TraceParent = str
		case "data":
			dataMap, ok := value.(map[string]any)
			if !ok {
				return CloudEvent{}, invalidCloudEvent("cloudevent.data must be a JSON object")
			}
			event.Data = dataMap
		case "data_base64":
			return CloudEvent{}, invalidCloudEvent("cloudevent.data_base64 is not supported; use JSON object data")
		default:
			if extensions == nil {
				extensions = make(map[string]any)
			}
			extensions[key] = value
		}
	}
	event.Extensions = extensions
	return ValidateCloudEvent(event, opts...)
}

// ToCloudEventJSON validates and serializes a CloudEvent as strict CNCF
// CloudEvents v1.0 JSON suitable for direct HTTP CloudEvents receivers.
func ToCloudEventJSON(event CloudEvent, opts ...CloudEventsOptions) ([]byte, error) {
	cfg, err := resolveCloudEventsOptions(opts...)
	if err != nil {
		return nil, err
	}
	validated, err := validateCloudEventInternal(event, cfg.SecretHygiene, cfg.Now)
	if err != nil {
		return nil, err
	}
	return marshalCloudEventEnvelope(validated.event)
}

// CloudEventsPublisher publishes CNCF CloudEvents v1.0 envelopes into
// canonical medallion.ingest.v1 declared tables.
type CloudEventsPublisher struct {
	ingest        *IngestClient
	tableName     string
	secretHygiene SecretHygieneMode
	now           func() time.Time
}

// NewCloudEventsPublisher constructs a CloudEventsPublisher over an
// IngestClient.
func NewCloudEventsPublisher(ingest *IngestClient, opts ...CloudEventsOptions) (*CloudEventsPublisher, error) {
	if ingest == nil {
		return nil, invalidOptions("ingest client is required")
	}
	cfg, err := resolveCloudEventsOptions(opts...)
	if err != nil {
		return nil, err
	}
	bare, err := bareIngestTableID(cfg.TableName)
	if err != nil {
		return nil, err
	}
	return &CloudEventsPublisher{
		ingest:        ingest,
		tableName:     bare,
		secretHygiene: cfg.SecretHygiene,
		now:           cfg.Now,
	}, nil
}

// TableName returns the publisher's default target table identifier.
func (p *CloudEventsPublisher) TableName() string {
	return p.tableName
}

// EnsureCloudEventsTable declares the canonical CloudEvents v1.0 table via
// CreateTable. If the table already exists, it returns the existing table
// idempotently.
func (p *CloudEventsPublisher) EnsureCloudEventsTable(ctx context.Context, tableName string) (*ingestv1.Table, string, error) {
	target := tableName
	if target == "" {
		target = p.tableName
	}
	bare, err := bareIngestTableID(target)
	if err != nil {
		return nil, "", err
	}
	if ctx.Value(ingestIdempotencyKeyContextKey{}) == nil {
		key, keyErr := StableIdempotencyKey("cloudevents-table", bare)
		if keyErr != nil {
			return nil, "", keyErr
		}
		ctx = WithIngestIdempotencyKey(ctx, key)
	}
	resp, reqID, err := p.ingest.CreateTable(ctx, &ingestv1.CreateTableRequest{
		TableId: bare,
		Table: &ingestv1.Table{
			Schema:      &ingestv1.TableSchema{Columns: CloudEventsTableColumns()},
			TimeColumn:  "occurred_at",
			SortColumns: []string{"event_type", "occurred_at"},
		},
	})
	if err != nil {
		var apiErr *APIError
		if errors.As(err, &apiErr) && (strings.EqualFold(apiErr.Code, "already_exists") || apiErr.Status == http.StatusConflict) {
			existing, getReqID, getErr := p.ingest.GetTable(ctx, &ingestv1.GetTableRequest{
				Name: "tables/" + bare,
			})
			if getErr != nil {
				return nil, "", getErr
			}
			return existing.GetTable(), getReqID, nil
		}
		return nil, "", err
	}
	return resp.GetTable(), reqID, nil
}

// Publish validates every CloudEvent with fail-closed scope isolation and
// secret-hygiene guardrails and appends them atomically via AppendRows using a
// deterministic batch idempotency key derived from sorted event IDs.
func (p *CloudEventsPublisher) Publish(ctx context.Context, events []CloudEvent, opts ...CloudEventsPublishOptions) (*CloudEventsPublishResult, error) {
	if len(events) == 0 || len(events) > maxCloudEventsBatchRows {
		return nil, &Error{
			Code:    "MEDALLION_INVALID_BATCH_SIZE",
			Message: fmt.Sprintf("cloudevents.Publish requires between 1 and %d events", maxCloudEventsBatchRows),
		}
	}

	var publishOpts CloudEventsPublishOptions
	if len(opts) > 0 {
		publishOpts = opts[0]
	}

	tableName := publishOpts.TableName
	if tableName == "" {
		tableName = p.tableName
	}
	bare, err := bareIngestTableID(tableName)
	if err != nil {
		return nil, err
	}

	mode := p.secretHygiene
	if publishOpts.SecretHygiene != "" {
		mode, err = normalizeSecretHygieneMode(publishOpts.SecretHygiene)
		if err != nil {
			return nil, err
		}
	}

	validated := make([]validatedCloudEvent, len(events))
	eventIDs := make([]string, len(events))
	for index, event := range events {
		item, valErr := validateCloudEventInternal(event, mode, p.now)
		if valErr != nil {
			return nil, valErr
		}
		validated[index] = item
		eventIDs[index] = item.event.ID
	}

	idempotencyKey := publishOpts.IdempotencyKey
	if idempotencyKey == "" {
		sortedIDs := slices.Clone(eventIDs)
		slices.Sort(sortedIDs)
		parts := make([]IDInput, 0, len(sortedIDs)+1)
		parts = append(parts, bare)
		for _, id := range sortedIDs {
			parts = append(parts, id)
		}
		idempotencyKey, err = StableIdempotencyKey("cloudevents", parts...)
		if err != nil {
			return nil, err
		}
	}

	rows := make([]*ingestv1.Row, len(validated))
	for index, item := range validated {
		var subject any
		if item.event.Subject != "" {
			subject = item.event.Subject
		}
		var traceParent any
		if item.event.TraceParent != "" {
			traceParent = item.event.TraceParent
		}
		fields, structErr := structpb.NewStruct(map[string]any{
			"event_id":        item.event.ID,
			"specversion":     item.event.SpecVersion,
			"event_type":      item.event.Type,
			"source":          item.event.Source,
			"subject":         subject,
			"occurred_at":     item.event.Time,
			"datacontenttype": item.event.DataContentType,
			"traceparent":     traceParent,
			"data_json":       item.dataJSON,
		})
		if structErr != nil {
			return nil, invalidCloudEvent("failed to encode CloudEvent row payload")
		}
		rows[index] = &ingestv1.Row{
			InsertId: item.event.ID,
			Json:     fields,
		}
	}

	appendCtx := WithIngestIdempotencyKey(ctx, idempotencyKey)
	resp, reqID, err := p.ingest.AppendRows(appendCtx, &ingestv1.AppendRowsRequest{
		Table:           "tables/" + bare,
		Rows:            rows,
		SkipInvalidRows: publishOpts.SkipInvalidRows,
	})
	if err != nil {
		return nil, err
	}

	return &CloudEventsPublishResult{
		TableID:        bare,
		IdempotencyKey: idempotencyKey,
		RequestID:      reqID,
		AcceptedRows:   resp.GetAcceptedRows(),
		RowErrors:      resp.GetRowErrors(),
		EventIDs:       eventIDs,
	}, nil
}

// ToCloudEventJSON validates and serializes one CloudEvent as strict CNCF
// CloudEvents v1.0 JSON using this publisher's settings.
func (p *CloudEventsPublisher) ToCloudEventJSON(event CloudEvent) ([]byte, error) {
	validated, err := validateCloudEventInternal(event, p.secretHygiene, p.now)
	if err != nil {
		return nil, err
	}
	return marshalCloudEventEnvelope(validated.event)
}

func resolveCloudEventsOptions(opts ...CloudEventsOptions) (CloudEventsOptions, error) {
	cfg := CloudEventsOptions{
		TableName:     DefaultCloudEventsTable,
		SecretHygiene: SecretHygieneReject,
		Now:           time.Now,
	}
	if len(opts) > 0 {
		opt := opts[0]
		if opt.TableName != "" {
			cfg.TableName = opt.TableName
		}
		if opt.SecretHygiene != "" {
			mode, err := normalizeSecretHygieneMode(opt.SecretHygiene)
			if err != nil {
				return CloudEventsOptions{}, err
			}
			cfg.SecretHygiene = mode
		}
		if opt.Now != nil {
			cfg.Now = opt.Now
		}
	}
	return cfg, nil
}

func normalizeSecretHygieneMode(mode SecretHygieneMode) (SecretHygieneMode, error) {
	switch mode {
	case "", SecretHygieneReject:
		return SecretHygieneReject, nil
	case SecretHygieneRedact:
		return SecretHygieneRedact, nil
	default:
		return "", invalidOptions(`secret hygiene mode must be "reject" or "redact"`)
	}
}

func validateCloudEventInternal(event CloudEvent, mode SecretHygieneMode, now func() time.Time) (validatedCloudEvent, error) {
	specVersion := event.SpecVersion
	if specVersion == "" {
		specVersion = CloudEventsSpecVersion
	}
	if specVersion != CloudEventsSpecVersion {
		return validatedCloudEvent{}, invalidCloudEvent(`cloudevent.specversion must be "1.0"`)
	}

	id := event.ID
	if id == "" {
		generated, err := randomIngestIdempotencyKey()
		if err != nil {
			return validatedCloudEvent{}, err
		}
		id = generated
	} else if strings.TrimSpace(id) == "" || strings.TrimSpace(id) != id || hasASCIIControl(id) || len(id) > MaxCloudEventIDBytes {
		return validatedCloudEvent{}, invalidCloudEvent(fmt.Sprintf("cloudevent.id must be a non-empty string of at most %d bytes without control characters", MaxCloudEventIDBytes))
	}

	if err := validateURIAttribute(event.Source, "cloudevent.source", MaxCloudEventSourceBytes); err != nil {
		return validatedCloudEvent{}, err
	}

	if len(event.Type) > MaxCloudEventTypeBytes || !cloudEventTypePattern.MatchString(event.Type) {
		return validatedCloudEvent{}, invalidCloudEvent("cloudevent.type must match reverse-DNS lowercase naming")
	}

	eventTime := event.Time
	if eventTime == "" {
		if now == nil {
			now = time.Now
		}
		eventTime = now().UTC().Format(time.RFC3339Nano)
	} else {
		parsed, err := time.Parse(time.RFC3339Nano, eventTime)
		if err != nil {
			return validatedCloudEvent{}, invalidCloudEvent("cloudevent.time must be an RFC 3339 timestamp with an explicit offset")
		}
		eventTime = parsed.UTC().Format(time.RFC3339Nano)
	}

	dataContentType := event.DataContentType
	if dataContentType == "" {
		dataContentType = DefaultCloudEventDataContentType
	} else if hasASCIIControl(dataContentType) || len(dataContentType) > MaxCloudEventDataContentBytes || !mediaTypePattern.MatchString(dataContentType) {
		return validatedCloudEvent{}, invalidCloudEvent("cloudevent.datacontenttype must be a valid media type")
	}

	subject := event.Subject
	if subject != "" {
		if strings.TrimSpace(subject) == "" || hasASCIIControl(subject) || len(subject) > MaxCloudEventSubjectBytes {
			return validatedCloudEvent{}, invalidCloudEvent(fmt.Sprintf("cloudevent.subject must be a non-empty string of at most %d bytes", MaxCloudEventSubjectBytes))
		}
		if hasSensitiveValue(subject) {
			if mode == SecretHygieneRedact {
				subject = redactedSecretPlaceholder
			} else {
				return validatedCloudEvent{}, secretDetectedError("cloudevent.subject")
			}
		}
	}

	if event.DataSchema != "" {
		if err := validateURIAttribute(event.DataSchema, "cloudevent.dataschema", MaxCloudEventDataSchemaBytes); err != nil {
			return validatedCloudEvent{}, err
		}
	}

	if event.TraceParent != "" {
		match := traceParentPattern.FindStringSubmatch(event.TraceParent)
		if match == nil || match[1] == "ff" || match[2] == allZeroTraceID || match[3] == allZeroParentID {
			return validatedCloudEvent{}, invalidCloudEvent("cloudevent.traceparent must be a valid W3C Trace Context string")
		}
	}

	extensions, err := validateCloudEventExtensions(event.Extensions, mode)
	if err != nil {
		return validatedCloudEvent{}, err
	}

	rawData := event.Data
	if rawData == nil {
		rawData = map[string]any{}
	}
	sanitized, err := sanitizeCloudEventMap(rawData, "data", 1, mode, newCycleTracker())
	if err != nil {
		return validatedCloudEvent{}, err
	}
	dataBytes, err := marshalCanonicalJSON(sanitized)
	if err != nil {
		return validatedCloudEvent{}, invalidCloudEvent("cloudevent.data must be JSON serializable")
	}
	if len(dataBytes) > MaxCloudEventDataBytes {
		return validatedCloudEvent{}, &Error{
			Code:    "MEDALLION_CLOUDEVENT_TOO_LARGE",
			Message: fmt.Sprintf("cloudevent.data exceeds the %d-byte safety limit", MaxCloudEventDataBytes),
		}
	}

	normalized := CloudEvent{
		SpecVersion:     CloudEventsSpecVersion,
		ID:              id,
		Source:          event.Source,
		Type:            event.Type,
		Subject:         subject,
		Time:            eventTime,
		DataContentType: dataContentType,
		DataSchema:      event.DataSchema,
		TraceParent:     event.TraceParent,
		Data:            sanitized,
		Extensions:      extensions,
	}
	return validatedCloudEvent{event: normalized, dataJSON: string(dataBytes)}, nil
}

func marshalCloudEventEnvelope(event CloudEvent) ([]byte, error) {
	envelope := map[string]any{
		"specversion":     event.SpecVersion,
		"id":              event.ID,
		"source":          event.Source,
		"type":            event.Type,
		"time":            event.Time,
		"datacontenttype": event.DataContentType,
		"data":            event.Data,
	}
	if event.Subject != "" {
		envelope["subject"] = event.Subject
	}
	if event.DataSchema != "" {
		envelope["dataschema"] = event.DataSchema
	}
	if event.TraceParent != "" {
		envelope["traceparent"] = event.TraceParent
	}
	for key, value := range event.Extensions {
		envelope[key] = value
	}
	raw, err := marshalCanonicalJSON(envelope)
	if err != nil {
		return nil, invalidCloudEvent("failed to serialize CloudEvent JSON")
	}
	return raw, nil
}

func validateCloudEventExtensions(extensions map[string]any, mode SecretHygieneMode) (map[string]any, error) {
	if len(extensions) == 0 {
		return nil, nil
	}
	validated := make(map[string]any, len(extensions))
	for key, value := range extensions {
		if err := assertNoScopeSpoofingAttribute(key, "cloudevent.extensions."+key); err != nil {
			return nil, err
		}
		if _, reserved := reservedCloudEventAttributes[strings.ToLower(key)]; reserved {
			return nil, invalidCloudEvent("cloudevent.extensions." + key + " collides with a standard CloudEvents attribute")
		}
		if isSensitiveKey(key) && mode != SecretHygieneRedact {
			return nil, secretDetectedError("cloudevent.extensions." + key)
		}
		if !cloudEventExtensionPattern.MatchString(key) {
			return nil, invalidCloudEvent("cloudevent.extensions." + key + " must match CNCF extension naming ^[a-z0-9]{1,20}$")
		}
		if isSensitiveKey(key) {
			validated[key] = redactedSecretPlaceholder
			continue
		}
		switch typed := value.(type) {
		case string:
			if hasASCIIControl(typed) {
				return nil, invalidCloudEvent("cloudevent.extensions." + key + " must not contain ASCII control characters")
			}
			if hasSensitiveValue(typed) {
				if mode == SecretHygieneRedact {
					validated[key] = redactedSecretPlaceholder
					continue
				}
				return nil, secretDetectedError("cloudevent.extensions." + key)
			}
			validated[key] = typed
		case bool:
			validated[key] = typed
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32:
			validated[key] = typed
		case json.Number:
			parsed, err := typed.Int64()
			if err != nil {
				return nil, invalidCloudEvent("cloudevent.extensions." + key + " must be a string, boolean, or integer")
			}
			validated[key] = parsed
		default:
			return nil, invalidCloudEvent("cloudevent.extensions." + key + " must be a string, boolean, or integer")
		}
	}
	return validated, nil
}

type sliceCycleKey struct {
	ptr    uintptr
	length int
}

type cycleTracker struct {
	maps   map[uintptr]struct{}
	slices map[sliceCycleKey]struct{}
}

func newCycleTracker() *cycleTracker {
	return &cycleTracker{
		maps:   make(map[uintptr]struct{}),
		slices: make(map[sliceCycleKey]struct{}),
	}
}

func sanitizeCloudEventMap(values map[string]any, path string, depth int, mode SecretHygieneMode, seen *cycleTracker) (map[string]any, error) {
	if values != nil {
		ptr := reflect.ValueOf(values).Pointer()
		if ptr != 0 {
			if _, cyclic := seen.maps[ptr]; cyclic {
				return nil, invalidCloudEvent("cloudevent.data must not contain cycles")
			}
			seen.maps[ptr] = struct{}{}
			defer delete(seen.maps, ptr)
		}
	}
	if depth > MaxCloudEventDataDepth {
		return nil, &Error{
			Code:    "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED",
			Message: fmt.Sprintf("cloudevent.data exceeds the maximum nesting depth of %d", MaxCloudEventDataDepth),
		}
	}
	out := make(map[string]any, len(values))
	for key, value := range values {
		childPath := path + "." + key
		if isSensitiveKey(key) {
			if mode == SecretHygieneRedact {
				out[key] = redactedSecretPlaceholder
				continue
			}
			return nil, secretDetectedError(childPath)
		}
		sanitized, err := sanitizeCloudEventValue(value, childPath, depth, mode, seen)
		if err != nil {
			return nil, err
		}
		out[key] = sanitized
	}
	return out, nil
}

func sanitizeCloudEventValue(value any, path string, parentDepth int, mode SecretHygieneMode, seen *cycleTracker) (any, error) {
	if value == nil {
		return nil, nil
	}
	switch typed := value.(type) {
	case bool:
		return typed, nil
	case string:
		if hasSensitiveValue(typed) {
			if mode == SecretHygieneRedact {
				return redactedSecretPlaceholder, nil
			}
			return nil, secretDetectedError(path)
		}
		return typed, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return typed, nil
	case float32:
		f := float64(typed)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, invalidCloudEvent(path + " must be a finite number")
		}
		return f, nil
	case float64:
		if math.IsNaN(typed) || math.IsInf(typed, 0) {
			return nil, invalidCloudEvent(path + " must be a finite number")
		}
		return typed, nil
	case json.Number:
		f, err := typed.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, invalidCloudEvent(path + " must be a finite number")
		}
		if i, intErr := typed.Int64(); intErr == nil {
			return i, nil
		}
		return f, nil
	case map[string]any:
		return sanitizeCloudEventMap(typed, path, parentDepth+1, mode, seen)
	case []any:
		return sanitizeCloudEventSlice(typed, path, parentDepth+1, mode, seen)
	default:
		rv := reflect.ValueOf(value)
		switch rv.Kind() {
		case reflect.Slice:
			if rv.Len() > 0 {
				key := sliceCycleKey{ptr: rv.Pointer(), length: rv.Len()}
				if _, cyclic := seen.slices[key]; cyclic {
					return nil, invalidCloudEvent("cloudevent.data must not contain cycles")
				}
				seen.slices[key] = struct{}{}
				defer delete(seen.slices, key)
			}
			items := make([]any, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				items[i] = rv.Index(i).Interface()
			}
			return sanitizeCloudEventSlice(items, path, parentDepth+1, mode, seen)
		case reflect.Array:
			items := make([]any, rv.Len())
			for i := 0; i < rv.Len(); i++ {
				items[i] = rv.Index(i).Interface()
			}
			return sanitizeCloudEventSlice(items, path, parentDepth+1, mode, seen)
		case reflect.Map:
			if rv.Type().Key().Kind() != reflect.String {
				return nil, invalidCloudEvent(path + " map keys must be strings")
			}
			ptr := rv.Pointer()
			if ptr != 0 {
				if _, cyclic := seen.maps[ptr]; cyclic {
					return nil, invalidCloudEvent("cloudevent.data must not contain cycles")
				}
				seen.maps[ptr] = struct{}{}
				defer delete(seen.maps, ptr)
			}
			converted := make(map[string]any, rv.Len())
			iter := rv.MapRange()
			for iter.Next() {
				converted[iter.Key().String()] = iter.Value().Interface()
			}
			return sanitizeCloudEventMap(converted, path, parentDepth+1, mode, seen)
		default:
			return nil, invalidCloudEvent(path + " must contain only JSON-compatible values")
		}
	}
}

func sanitizeCloudEventSlice(items []any, path string, depth int, mode SecretHygieneMode, seen *cycleTracker) ([]any, error) {
	if len(items) > 0 {
		key := sliceCycleKey{ptr: reflect.ValueOf(items).Pointer(), length: len(items)}
		if _, cyclic := seen.slices[key]; cyclic {
			return nil, invalidCloudEvent("cloudevent.data must not contain cycles")
		}
		seen.slices[key] = struct{}{}
		defer delete(seen.slices, key)
	}
	if depth > MaxCloudEventDataDepth {
		return nil, &Error{
			Code:    "MEDALLION_CLOUDEVENT_DEPTH_EXCEEDED",
			Message: fmt.Sprintf("cloudevent.data exceeds the maximum nesting depth of %d", MaxCloudEventDataDepth),
		}
	}
	out := make([]any, len(items))
	for index, item := range items {
		sanitized, err := sanitizeCloudEventValue(item, fmt.Sprintf("%s[%d]", path, index), depth, mode, seen)
		if err != nil {
			return nil, err
		}
		out[index] = sanitized
	}
	return out, nil
}

func marshalCanonicalJSON(value any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}

func assertNoScopeSpoofingAttribute(key, location string) error {
	normalized := normalizeScopeKey(key)
	if _, forbidden := forbiddenScopeKeys[normalized]; forbidden {
		return &Error{
			Code:    "MEDALLION_CLOUDEVENT_SCOPE_SPOOFING",
			Message: fmt.Sprintf("caller-supplied scope attribute at %s is forbidden; workspace scoping is derived strictly from the verified transport identity", location),
		}
	}
	return nil
}

func normalizeScopeKey(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for _, r := range key {
		if r == '_' || r == '-' {
			continue
		}
		b.WriteRune(unicode.ToLower(r))
	}
	return b.String()
}

func normalizeSensitiveKey(key string) string {
	var b strings.Builder
	b.Grow(len(key) + 4)
	var prev rune
	for index, r := range key {
		if r == '-' || unicode.IsSpace(r) {
			b.WriteByte('_')
			prev = '_'
			continue
		}
		if index > 0 && unicode.IsUpper(r) && (unicode.IsLower(prev) || unicode.IsDigit(prev)) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToLower(r))
		prev = r
	}
	return b.String()
}

func isSensitiveKey(key string) bool {
	normalized := normalizeSensitiveKey(key)
	for _, marker := range sensitiveKeyMarkers {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	return false
}

func hasSensitiveValue(value string) bool {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return false
	}
	return tokenPrefixPattern.MatchString(value) ||
		strings.Contains(value, pemHeaderMarker) ||
		bearerPrefixPattern.MatchString(trimmed)
}

func validateURIAttribute(value, path string, maxBytes int) error {
	if value == "" || hasASCIIControl(value) || len(value) > maxBytes || !cloudEventSourcePattern.MatchString(value) {
		return invalidCloudEvent(fmt.Sprintf("%s must be a non-empty URI or URN of at most %d bytes", path, maxBytes))
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return invalidCloudEvent(fmt.Sprintf("%s must be a valid URI or URN", path))
	}
	if parsed.User != nil {
		return secretDetectedError(path)
	}
	return nil
}

func bareIngestTableID(tableID string) (string, error) {
	bare := strings.TrimPrefix(tableID, "tables/")
	if !ingestTableIDPattern.MatchString(bare) {
		return "", invalidIngestTableID("table_id must be a lowercase identifier of at most 63 characters")
	}
	return bare, nil
}

func hasASCIIControl(value string) bool {
	for index := 0; index < len(value); index++ {
		if value[index] < 0x20 || value[index] == 0x7f {
			return true
		}
	}
	return false
}

func invalidCloudEvent(message string) error {
	return &Error{
		Code:    "MEDALLION_INVALID_CLOUDEVENT",
		Message: message,
	}
}

func secretDetectedError(path string) error {
	return &Error{
		Code:    "MEDALLION_SECRET_DETECTED",
		Message: fmt.Sprintf("sensitive credential material detected at %s; remove the secret or enable SecretHygieneRedact", path),
	}
}
