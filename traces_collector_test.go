package velakite

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// gotSpan is one span as the collector read it.
type gotSpan struct {
	traceID, spanID, parentID, name string
	kind                            int
	start, end                      int64
	attributes                      map[string]any
	errors                          []map[string]any
	failed                          bool
	message                         string
}

// collector is a local stand-in for Velakite's ingest that reads OTLP JSON
// strictly: an unknown field, a wrong id, time or value is a problem, and so
// is a traceparent on one of the SDK's own requests.
type collector struct {
	mu       sync.Mutex
	spans    []gotSpan
	resource map[string]any
	headers  []http.Header
	errors   []map[string]any
	logs     []map[string]any
	problems []string
	statuses []int // of the next answers to spans; 200 when empty
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body io.Reader = r.Body
	if r.Header.Get("Content-Encoding") == "gzip" {
		body, _ = gzip.NewReader(r.Body)
	}
	raw, _ := io.ReadAll(body)
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.Header.Get("Traceparent") != "" {
		c.problems = append(c.problems, "own request "+r.URL.Path+" was traced")
	}
	status := http.StatusOK
	switch r.URL.Path {
	case "/otlp/v1/traces":
		c.headers = append(c.headers, r.Header.Clone())
		if len(c.statuses) > 0 {
			status, c.statuses = c.statuses[0], c.statuses[1:]
		}
		spans, err := c.read(raw)
		if err != nil {
			c.problems = append(c.problems, err.Error())
		} else if status == http.StatusOK {
			c.spans = append(c.spans, spans...)
		}
	case "/v1/errors":
		var b struct{ Events []map[string]any }
		_ = json.Unmarshal(raw, &b)
		c.errors = append(c.errors, b.Events...)
	case "/v1/logs":
		var lines []map[string]any
		_ = json.Unmarshal(raw, &lines)
		c.logs = append(c.logs, lines...)
	}
	w.WriteHeader(status)
	_, _ = w.Write([]byte(`{}`))
}

type strictAttribute struct {
	Key   string `json:"key"`
	Value struct {
		String *string  `json:"stringValue"`
		Bool   *bool    `json:"boolValue"`
		Int    *string  `json:"intValue"`
		Double *float64 `json:"doubleValue"`
		Array  *struct {
			Values []json.RawMessage `json:"values"`
		} `json:"arrayValue"`
	} `json:"value"`
}

type strictSpan struct {
	TraceID      string            `json:"traceId"`
	SpanID       string            `json:"spanId"`
	ParentSpanID *string           `json:"parentSpanId"`
	Name         string            `json:"name"`
	Kind         int               `json:"kind"`
	Start        string            `json:"startTimeUnixNano"`
	End          string            `json:"endTimeUnixNano"`
	Attributes   []strictAttribute `json:"attributes"`
	Events       []struct {
		Time       string            `json:"timeUnixNano"`
		Name       string            `json:"name"`
		Attributes []strictAttribute `json:"attributes"`
	} `json:"events"`
	Status *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"status"`
}

// read checks an ExportTraceServiceRequest and answers its spans.
func (c *collector) read(raw []byte) ([]gotSpan, error) {
	var body struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []strictAttribute `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Scope struct {
					Name    string `json:"name"`
					Version string `json:"version"`
				} `json:"scope"`
				Spans []strictSpan `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&body); err != nil {
		return nil, err
	}
	var out []gotSpan
	for _, r := range body.ResourceSpans {
		resource, err := readAttributes(r.Resource.Attributes)
		if err != nil {
			return nil, err
		}
		c.resource = resource
		for _, s := range r.ScopeSpans {
			for _, span := range s.Spans {
				got, err := readSpan(span)
				if err != nil {
					return nil, fmt.Errorf("%q: %w", span.Name, err)
				}
				out = append(out, got)
			}
		}
	}
	return out, nil
}

func readSpan(s strictSpan) (gotSpan, error) {
	g := gotSpan{traceID: s.TraceID, spanID: s.SpanID, name: s.Name, kind: s.Kind}
	if !isHexID(s.TraceID, 32) || !isHexID(s.SpanID, 16) {
		return g, fmt.Errorf("wrong ids %q %q", s.TraceID, s.SpanID)
	}
	if s.ParentSpanID != nil {
		if g.parentID = *s.ParentSpanID; !isHexID(g.parentID, 16) {
			return g, fmt.Errorf("wrong parent %q", g.parentID)
		}
	}
	if s.Name == "" || s.Kind < 1 || s.Kind > 5 {
		return g, fmt.Errorf("wrong name or kind %d", s.Kind)
	}
	var err1, err2, err3 error
	g.start, err1 = readNanos(s.Start)
	g.end, err2 = readNanos(s.End)
	g.attributes, err3 = readAttributes(s.Attributes)
	if err1 != nil || err2 != nil || err3 != nil || g.end < g.start {
		return g, fmt.Errorf("wrong times or attributes: %w", errors.Join(err1, err2, err3))
	}
	for _, e := range s.Events {
		attrs, err := readAttributes(e.Attributes)
		if _, bad := readNanos(e.Time); err != nil || bad != nil || e.Name != "exception" {
			return g, fmt.Errorf("wrong event %+v", e)
		}
		g.errors = append(g.errors, attrs)
	}
	if s.Status != nil {
		g.failed, g.message = s.Status.Code == 2, s.Status.Message
	}
	return g, nil
}

func isHexID(id string, n int) bool {
	return len(id) == n && regexp.MustCompile(`^[0-9a-f]+$`).MatchString(id) && strings.Trim(id, "0") != ""
}

func readNanos(s string) (int64, error) {
	if len(s) != 19 {
		return 0, fmt.Errorf("time %q is not in nanoseconds", s)
	}
	return strconv.ParseInt(s, 10, 64)
}

func readAttributes(list []strictAttribute) (map[string]any, error) {
	out := map[string]any{}
	for _, a := range list {
		if _, twice := out[a.Key]; twice || a.Key == "" {
			return nil, fmt.Errorf("wrong or repeated key %q", a.Key)
		}
		v := a.Value
		set := 0
		if v.String != nil {
			out[a.Key], set = *v.String, set+1
		}
		if v.Bool != nil {
			out[a.Key], set = *v.Bool, set+1
		}
		if v.Int != nil {
			n, err := strconv.ParseInt(*v.Int, 10, 64)
			if err != nil {
				return nil, err
			}
			out[a.Key], set = n, set+1
		}
		if v.Double != nil {
			out[a.Key], set = *v.Double, set+1
		}
		if v.Array != nil {
			out[a.Key], set = fmt.Sprintf("%s", v.Array.Values), set+1
		}
		if set != 1 {
			return nil, fmt.Errorf("%q has %d values", a.Key, set)
		}
	}
	return out, nil
}

// tracedClient starts a collector and a client that sends to it, every
// trace kept unless o says otherwise.
func tracedClient(t *testing.T, o Options) (*Client, *collector) {
	t.Helper()
	at := &collector{}
	srv := httptest.NewServer(at)
	o.SecretKey, o.Project, o.PublicKey = testKey, "prj_1", testPublicKey
	o.Endpoint, o.FlushInterval = srv.URL+"/v1/events", -1
	o.Service, o.Release, o.Environment = "api", "1.4.0", "staging"
	if o.Tracing == nil {
		o.Tracing = &TracingOptions{SampleRate: 1}
	}
	c, err := New(o)
	if err != nil {
		t.Fatal(err)
	}
	c.sleep = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() {
		_ = c.Shutdown(context.Background())
		srv.Close()
		at.mu.Lock()
		defer at.mu.Unlock()
		for _, p := range at.problems {
			t.Error("not OTLP: ", p)
		}
	})
	return c, at
}

// flushed sends what waits and answers every span the collector has.
func (c *collector) flushed(t *testing.T, client *Client) []gotSpan {
	t.Helper()
	if err := client.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]gotSpan(nil), c.spans...)
}

// named is the one span with this name and kind.
func named(t *testing.T, spans []gotSpan, name string, kind int) gotSpan {
	t.Helper()
	for _, s := range spans {
		if s.name == name && s.kind == kind {
			return s
		}
	}
	t.Fatalf("no span %q of kind %d in %+v", name, kind, spans)
	return gotSpan{}
}
