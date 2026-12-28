package velakite

import (
	"encoding/json"
	"strconv"
	"time"
)

// The parts of OTLP's ExportTraceServiceRequest the SDK writes, as OTLP
// JSON: ids in hex, 64-bit numbers as text.
type (
	otlpRequest struct {
		ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
	}
	otlpResourceSpans struct {
		Resource   otlpResource     `json:"resource"`
		ScopeSpans []otlpScopeSpans `json:"scopeSpans"`
	}
	otlpResource struct {
		Attributes []otlpAttribute `json:"attributes"`
	}
	otlpScopeSpans struct {
		Scope otlpScope         `json:"scope"`
		Spans []json.RawMessage `json:"spans"`
	}
	otlpScope struct {
		Name    string `json:"name"`
		Version string `json:"version"`
	}
	otlpSpan struct {
		TraceID      string          `json:"traceId"`
		SpanID       string          `json:"spanId"`
		ParentSpanID string          `json:"parentSpanId,omitempty"`
		Name         string          `json:"name"`
		Kind         int             `json:"kind"`
		Start        string          `json:"startTimeUnixNano"`
		End          string          `json:"endTimeUnixNano"`
		Attributes   []otlpAttribute `json:"attributes"`
		Events       []otlpEvent     `json:"events,omitempty"`
		Status       *otlpStatus     `json:"status,omitempty"`
	}
	otlpEvent struct {
		Time       string          `json:"timeUnixNano"`
		Name       string          `json:"name"`
		Attributes []otlpAttribute `json:"attributes"`
	}
	otlpStatus struct {
		Code    int    `json:"code"`
		Message string `json:"message,omitempty"`
	}
	otlpAttribute struct {
		Key   string         `json:"key"`
		Value map[string]any `json:"value"`
	}
)

// request puts the resource and the scope around encoded spans.
func (t *tracer) request(batch []json.RawMessage) otlpRequest {
	o := &t.client.opts
	resource := texts(
		"service.name", o.Service,
		"service.version", o.Release,
		"deployment.environment.name", o.Environment,
		"host.name", hostname(),
		"telemetry.sdk.name", "velakite-go",
		"telemetry.sdk.language", "go",
		"telemetry.sdk.version", Version,
	)
	return otlpRequest{ResourceSpans: []otlpResourceSpans{{
		Resource:   otlpResource{Attributes: resource},
		ScopeSpans: []otlpScopeSpans{{Scope: otlpScope{Name: "github.com/velakite/velakite-go", Version: Version}, Spans: batch}},
	}}}
}

// encodeSpan writes one ended span. Nothing changes a span after its end,
// but a late SetAttribute may still be reading it, so it takes the lock.
func encodeSpan(s *Span) otlpSpan {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := otlpSpan{TraceID: s.traceID, SpanID: s.spanID, ParentSpanID: s.parentID, Name: s.name, Kind: s.kind,
		Start: nanos(s.start), End: nanos(s.end), Attributes: make([]otlpAttribute, 0, len(s.attributes))}
	if out.Name == "" {
		out.Name = "span"
	}
	for _, a := range s.attributes {
		out.Attributes = append(out.Attributes, otlpAttribute{a.key, otlpValue(a.value)})
	}
	for _, e := range s.errors {
		out.Events = append(out.Events, otlpEvent{Time: nanos(e.at), Name: "exception", Attributes: texts(
			"exception.type", e.kind, "exception.message", e.message, "exception.stacktrace", e.stack)})
	}
	if s.failed {
		out.Status = &otlpStatus{Code: 2, Message: s.message}
	}
	return out
}

func nanos(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }

// texts writes key and value pairs, leaving out empty values.
func texts(pairs ...string) []otlpAttribute {
	var out []otlpAttribute
	for i := 0; i+1 < len(pairs); i += 2 {
		if pairs[i+1] != "" {
			out = append(out, otlpAttribute{pairs[i], otlpValue(pairs[i+1])})
		}
	}
	return out
}

func otlpValue(v any) map[string]any {
	switch x := v.(type) {
	case bool:
		return map[string]any{"boolValue": x}
	case int64:
		return map[string]any{"intValue": strconv.FormatInt(x, 10)}
	case float64:
		return map[string]any{"doubleValue": x}
	case []any:
		values := make([]map[string]any, 0, len(x))
		for _, item := range x {
			values = append(values, otlpValue(item))
		}
		return map[string]any{"arrayValue": map[string]any{"values": values}}
	}
	s, _ := v.(string)
	return map[string]any{"stringValue": s}
}
