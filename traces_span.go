package velakite

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"time"
)

// OTLP's numbers for a span's kind.
const (
	kindInternal = 1
	kindServer   = 2
	kindClient   = 3
)

// The limits of one span; past them attributes and errors are left out.
const (
	maxSpanAttributes = 64
	maxSpanValue      = 4096
	maxSpanList       = 64
	maxSpanErrors     = 5
	maxSpanName       = 300
)

// Span is one timed step of a trace. Make one with Client.StartSpan. It is
// safe for use by many goroutines, and every method works on a nil *Span.
type Span struct {
	tracer          *tracer
	traceID, spanID string
	parentID        string
	sampled         bool
	rate            float64  // the trace was drawn at; 0 when a caller drew it and didn't say
	others          []string // other vendors' tracestate members, passed on
	kind            int
	origin, start   time.Time

	mu         sync.Mutex
	name       string
	end        time.Time
	attributes []spanAttribute
	errors     []spanError
	failed     bool
	message    string
}

type spanAttribute struct {
	key   string
	value any // string, bool, int64, float64 or a []any of those
}

type spanError struct {
	at                   time.Time
	kind, message, stack string
}

// TraceID is the trace's id, 32 hex characters, or "" on a nil span.
func (s *Span) TraceID() string {
	if s == nil {
		return ""
	}
	return s.traceID
}

// SpanID is the span's id, 16 hex characters, or "" on a nil span.
func (s *Span) SpanID() string {
	if s == nil {
		return ""
	}
	return s.spanID
}

// SetAttribute sets one attribute; a nil value takes it off. Text, numbers,
// booleans and slices of them are kept as they are, anything else as text.
// Values in db.query.text become ? and queries are cut from url.full before
// the span is sent.
func (s *Span) SetAttribute(key string, value any) {
	if s == nil || !s.sampled || key == "" {
		return
	}
	v := attributeValue(value)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.end.IsZero() {
		s.set(key, v)
	}
}

// set stores one cleaned value. The caller holds s.mu.
func (s *Span) set(key string, v any) {
	for i := range s.attributes {
		if s.attributes[i].key != key {
			continue
		}
		if v == nil {
			s.attributes = append(s.attributes[:i], s.attributes[i+1:]...)
		} else {
			s.attributes[i].value = v
		}
		return
	}
	if v != nil && len(s.attributes) < maxSpanAttributes {
		s.attributes = append(s.attributes, spanAttribute{key, v})
	}
}

// text is an attribute as text, or "". The caller holds s.mu.
func (s *Span) text(key string) string {
	for _, a := range s.attributes {
		if a.key == key {
			return fmt.Sprint(a.value)
		}
	}
	return ""
}

// RecordError marks the span as failed and keeps err on it. A nil err does
// nothing, so the error of a call can be given as it comes.
func (s *Span) RecordError(err error) {
	if s == nil || !s.sampled || err == nil {
		return
	}
	message := fmt.Sprint(err) // unlike err.Error(), safe on a nil pointer
	s.addError(fmt.Sprintf("%T", err), message, "")
	s.fail(message)
}

// addError keeps an error on the span.
func (s *Span) addError(kind, message, stack string) {
	if s == nil || !s.sampled {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.end.IsZero() && len(s.errors) < maxSpanErrors {
		s.errors = append(s.errors, spanError{s.now(), kind, cut(message, maxSpanValue), cut(stack, 2*maxSpanValue)})
	}
}

// fail marks the span as failed.
func (s *Span) fail(message string) {
	if s == nil || !s.sampled {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.end.IsZero() {
		s.failed, s.message = true, cut(message, 1024)
	}
}

// End ends the span and queues it. Only the first call counts.
func (s *Span) End() {
	if s == nil || !s.sampled {
		return
	}
	s.mu.Lock()
	if !s.end.IsZero() {
		s.mu.Unlock()
		return
	}
	s.end = s.now()
	s.hide()
	s.mu.Unlock()
	s.tracer.add(s)
}

// now is the time on the clock of the span's local root.
func (s *Span) now() time.Time { return s.origin.Add(time.Since(s.origin)) }

// hide takes values out of statements and addresses, and out of what a
// database's error quotes, before the span is queued. A server span with a
// route is named after it. The caller holds s.mu.
func (s *Span) hide() {
	system := s.text("db.system.name")
	if system == "" {
		system = s.text("db.system")
	}
	for i, a := range s.attributes {
		text, ok := a.value.(string)
		if !ok {
			continue
		}
		switch a.key {
		case "db.query.text", "db.statement":
			s.attributes[i].value = scrubStatement(text, system)
		case "url.full", "http.url", "http.target":
			s.attributes[i].value = cleanURL(text)
		case "http.route":
			if s.kind == kindServer {
				s.name = s.text("http.request.method") + " " + text
			}
		}
	}
	if system != "" {
		s.message = scrubQuoted(s.message)
		for i := range s.errors {
			s.errors[i].message = scrubQuoted(s.errors[i].message)
			s.errors[i].stack = scrubQuoted(s.errors[i].stack)
		}
	}
	s.name = cut(s.name, maxSpanName)
}

// attributeValue turns v into what OTLP holds, or nil for none and for a
// value whose own encoding panics.
func attributeValue(v any) (out any) {
	defer func() {
		if recover() != nil {
			out = nil
		}
	}()
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		return cut(x, maxSpanValue)
	case bool:
		return x
	case int:
		return int64(x)
	case error:
		return cut(fmt.Sprint(x), maxSpanValue)
	case time.Time:
		return x.Format(time.RFC3339Nano)
	case []byte:
		return cut(string(x), maxSpanValue)
	case fmt.Stringer:
		return cut(fmt.Sprint(x), maxSpanValue)
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.String:
		return cut(r.String(), maxSpanValue)
	case reflect.Bool:
		return r.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return r.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if r.Uint() <= math.MaxInt64 {
			return int64(r.Uint())
		}
	case reflect.Float32, reflect.Float64:
		if f := r.Float(); !math.IsNaN(f) && !math.IsInf(f, 0) {
			return f
		}
	case reflect.Slice, reflect.Array:
		if e := r.Type().Elem().Kind(); e <= reflect.Float64 && e != reflect.Uintptr || e == reflect.String {
			list := make([]any, 0, min(r.Len(), maxSpanList))
			for i := 0; i < cap(list); i++ {
				list = append(list, attributeValue(r.Index(i).Interface()))
			}
			return list
		}
	}
	if b, err := json.Marshal(v); err == nil {
		return cut(string(b), maxSpanValue)
	}
	return cut(fmt.Sprint(v), maxSpanValue)
}

// cut keeps at most n bytes of s, as valid UTF-8.
func cut(s string, n int) string {
	if len(s) > n {
		s = s[:n]
	}
	return strings.ToValidUTF8(s, "")
}
