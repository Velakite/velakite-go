package velakite

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	callerTrace = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpan  = "00f067aa0ba902b7"
)

func TestStartSpan(t *testing.T) {
	c, at := tracedClient(t, Options{})
	ctx, outer := c.StartSpan(context.Background(), "outer")
	inner, span := c.StartSpan(ctx, "inner")
	if SpanFromContext(inner) != span || SpanFromContext(ctx) != outer {
		t.Error("the context doesn't carry its span")
	}
	span.SetAttribute("n", 3)
	span.SetAttribute("rate", 1.5)
	span.SetAttribute("ok", true)
	span.SetAttribute("wait", 2*time.Second)
	span.SetAttribute("gone", "x")
	span.SetAttribute("gone", nil)
	span.SetAttribute("list", []string{"a"})
	span.SetAttribute("map", map[string]int{"a": 1})
	span.RecordError(nil)
	span.RecordError(errors.New("too far"))
	span.End()
	span.End()
	span.SetAttribute("late", 1)
	outer.End()

	spans := at.flushed(t, c)
	if len(spans) != 2 {
		t.Fatalf("%d spans, want 2", len(spans))
	}
	o, i := named(t, spans, "outer", kindInternal), named(t, spans, "inner", kindInternal)
	if i.traceID != o.traceID || i.parentID != o.spanID || o.parentID != "" || i.start < o.start || i.end > o.end {
		t.Errorf("inner isn't inside outer: %+v %+v", i, o)
	}
	want := map[string]any{"velakite.sample_rate": int64(1), "n": int64(3), "rate": 1.5, "ok": true, "wait": "2s",
		"list": `[{"stringValue":"a"}]`, "map": `{"a":1}`}
	want["velakite.sample_rate"] = 1.0
	if len(i.attributes) != len(want) {
		t.Errorf("attributes = %v", i.attributes)
	}
	for k, v := range want {
		if i.attributes[k] != v {
			t.Errorf("%s = %v, want %v", k, i.attributes[k], v)
		}
	}
	if !i.failed || i.message != "too far" || i.errors[0]["exception.type"] != "*errors.errorString" {
		t.Errorf("error = %+v", i)
	}
	for k, v := range map[string]any{"service.name": "api", "service.version": "1.4.0", "deployment.environment.name": "staging",
		"telemetry.sdk.name": "velakite-go", "telemetry.sdk.version": Version} {
		if at.resource[k] != v {
			t.Errorf("resource %s = %v, want %v", k, at.resource[k], v)
		}
	}
	h := at.headers[0]
	if h.Get("Authorization") != "Bearer "+testPublicKey || h.Get("Content-Type") != "application/json" || h.Get("Content-Encoding") != "gzip" {
		t.Errorf("headers = %v", h)
	}
}

type badValue struct{}

func (badValue) MarshalJSON() ([]byte, error) { panic("no") }

type pointerError struct{ text string }

func (e *pointerError) Error() string { return e.text }

func TestBadValuesNeverPanic(t *testing.T) {
	c, at := tracedClient(t, Options{})
	_, s := c.StartSpan(context.Background(), "x")
	var none *pointerError
	s.SetAttribute("json", badValue{})
	s.SetAttribute("error", none)
	s.RecordError(none)
	s.End()
	if got := named(t, at.flushed(t, c), "x", kindInternal); !got.failed {
		t.Errorf("span = %+v", got)
	}
}

func TestTracingOff(t *testing.T) {
	c, _, _ := newTestClient(t, Options{})
	ctx, span := c.StartSpan(context.Background(), "x")
	span.SetAttribute("a", 1)
	span.RecordError(errors.New("x"))
	span.End()
	if span != nil || SpanFromContext(ctx) != nil || span.TraceID() != "" {
		t.Error("a span was made with tracing off")
	}
	if c.Transport(nil) != http.DefaultTransport {
		t.Error("Transport wraps with tracing off")
	}
}

func TestTracingNeedsPublicKey(t *testing.T) {
	t.Setenv("VELAKITE_PUBLIC_KEY", "")
	var got error
	c, _, _ := newTestClient(t, Options{Tracing: &TracingOptions{}, OnError: func(err error) { got = err }})
	if c.traces != nil || got == nil || !strings.Contains(got.Error(), "PublicKey") {
		t.Errorf("tracer = %v, error = %v", c.traces, got)
	}
}

func TestSampling(t *testing.T) {
	c, at := tracedClient(t, Options{Tracing: &TracingOptions{}})
	kept := 0
	for i := 0; i < 5000; i++ {
		ctx, root := c.StartSpan(context.Background(), "root")
		_, child := c.StartSpan(ctx, "child")
		if child.sampled != root.sampled {
			t.Fatal("a child was sampled apart from its trace")
		}
		if root.sampled {
			kept++
		}
	}
	if kept < 350 || kept > 650 {
		t.Errorf("%d of 5000 kept, want about 500", kept)
	}
	if len(at.flushed(t, c)) != 0 {
		t.Error("spans were sent before they ended")
	}
	never, _ := tracedClient(t, Options{Tracing: &TracingOptions{SampleRate: -1}})
	if _, s := never.StartSpan(context.Background(), "x"); s.sampled {
		t.Error("a negative rate kept a trace")
	}
}

func TestSpansNestUnderConcurrency(t *testing.T) {
	c, at := tracedClient(t, Options{})
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, root := c.StartSpan(context.Background(), "root")
			defer root.End()
			root.SetAttribute("i", i)
			var inner sync.WaitGroup
			for range 3 {
				inner.Add(1)
				go func() {
					defer inner.Done()
					_, s := c.StartSpan(ctx, "child")
					s.SetAttribute("i", i)
					root.SetAttribute("shared", i)
					s.End()
				}()
			}
			inner.Wait()
		}()
	}
	wg.Wait()
	spans := at.flushed(t, c)
	roots := map[string]gotSpan{}
	for _, s := range spans {
		if s.name == "root" {
			roots[s.spanID] = s
		}
	}
	if len(spans) != 200 || len(roots) != 50 {
		t.Fatalf("%d spans, %d roots", len(spans), len(roots))
	}
	for _, s := range spans {
		if r := roots[s.parentID]; s.name == "child" && (r.traceID != s.traceID || r.attributes["i"] != s.attributes["i"]) {
			t.Errorf("child %v under root %v", s.attributes, r.attributes)
		}
	}
}

func TestErrorsAndLogsCarryTheSpan(t *testing.T) {
	c, at := tracedClient(t, Options{Tracing: &TracingOptions{SampleRate: -1}})
	logs, err := NewLogs(testPublicKey, WithLogsEndpoint(strings.Replace(c.opts.Endpoint, "events", "logs", 1)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, span := c.StartSpan(context.Background(), "x")
	c.CaptureError(ctx, errors.New("a"))
	c.CaptureMessage(ctx, "b", ErrorLevelInfo)
	c.CaptureError(ctx, errors.New("c"), WithTrace(callerTrace, callerSpan))
	logs.Info(ctx, "line")
	logs.Info(context.Background(), "outside")
	_ = logs.Close(context.Background())
	_ = c.Flush(context.Background())
	for i, want := range []string{span.TraceID(), span.TraceID(), callerTrace} {
		if got := at.errors[i]["trace_id"]; got != want {
			t.Errorf("error %d has trace %v, want %s", i, got, want)
		}
	}
	if at.logs[0]["trace_id"] != span.TraceID() || at.logs[0]["span_id"] != span.SpanID() || at.logs[1]["trace_id"] != nil {
		t.Errorf("logs = %v", at.logs)
	}
}

func TestSpansOnShutdown(t *testing.T) {
	c, at := tracedClient(t, Options{})
	for range 30 {
		_, s := c.StartSpan(context.Background(), "x")
		s.End()
	}
	_, late := c.StartSpan(context.Background(), "late")
	if err := c.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	late.End()
	if _, s := c.StartSpan(context.Background(), "after"); s != nil {
		t.Error("a span was made after Shutdown")
	}
	if n := len(at.flushed(t, c)); n != 30 {
		t.Errorf("%d spans, want 30", n)
	}
}

func TestSpansGoByThemselves(t *testing.T) {
	c, at := tracedClient(t, Options{})
	for range spansFlushAt {
		_, s := c.StartSpan(context.Background(), "x")
		s.End()
	}
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		at.mu.Lock()
		n := len(at.spans)
		at.mu.Unlock()
		if n == spansFlushAt {
			return
		}
	}
	t.Error("100 waiting spans were not sent")
}

func TestSpansRetry(t *testing.T) {
	c, at := tracedClient(t, Options{})
	at.statuses = []int{503, 429, 200, 400}
	_, s := c.StartSpan(context.Background(), "kept")
	s.End()
	if n := len(at.flushed(t, c)); n != 1 {
		t.Fatalf("%d spans, want 1", n)
	}
	_, s = c.StartSpan(context.Background(), "refused")
	s.End()
	var e *SpansError
	if err := c.Flush(context.Background()); !errors.As(err, &e) || e.Status != 400 || e.Spans != 1 {
		t.Errorf("error = %v", err)
	}
	if len(at.headers) != 4 {
		t.Errorf("%d requests, want 4", len(at.headers))
	}
}

// stuckTransport holds every request until it is let go.
type stuckTransport struct{ let chan struct{} }

func (s stuckTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	select {
	case <-s.let:
	case <-r.Context().Done():
	}
	return nil, errors.New("down")
}

func TestSpansHeldWhileTheNetworkIsDown(t *testing.T) {
	stuck := stuckTransport{make(chan struct{})}
	c, _ := tracedClient(t, Options{MaxRetries: -1, HTTPClient: &http.Client{Transport: stuck}, OnError: func(error) {}})
	began := time.Now()
	for i := range 1500 {
		_, s := c.StartSpan(context.Background(), "x")
		s.End()
		if i == 200 {
			time.Sleep(20 * time.Millisecond) // the first batch is on its way
		}
	}
	if took := time.Since(began); took > time.Second {
		t.Errorf("the program waited %s", took)
	}
	q := &c.traces.queue
	q.mu.Lock()
	held, dropped := len(q.spans)+q.onWire, q.dropped
	q.mu.Unlock()
	if held != maxSpans || dropped != 500 {
		t.Errorf("held %d and dropped %d, want 1000 and 500", held, dropped)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := c.traces.flush(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("flush past its time = %v", err)
	}
	close(stuck.let)
}

func TestTraceparent(t *testing.T) {
	good := "00-" + callerTrace + "-" + callerSpan + "-01"
	p := parseTraceparent(http.Header{"Traceparent": {good}})
	if p == nil || p.traceID != callerTrace || p.spanID != callerSpan || !p.sampled {
		t.Fatalf("parsed %+v", p)
	}
	if later := parseTraceparent(http.Header{"Traceparent": {"cc-" + callerTrace + "-" + callerSpan + "-02-more"}}); later == nil || later.sampled {
		t.Errorf("a later version = %+v", later)
	}
	for _, bad := range [][]string{nil, {""}, {good, good}, {good + "-x"}, {"ff" + good[2:]}, {strings.ToUpper(good)},
		{"00-" + strings.Repeat("0", 32) + "-" + callerSpan + "-01"}, {"00-" + callerTrace + "-0000000000000000-01"}} {
		if parseTraceparent(http.Header{"Traceparent": bad}) != nil {
			t.Errorf("%q was taken", bad)
		}
	}
}

func TestPropagateTo(t *testing.T) {
	u, _ := url.Parse("https://api.acme.com/v1/orders")
	for target, want := range map[string]bool{
		"api.acme.com": true, "acme.com": false, "https://api.acme.com": true, "https://api.acme.com/": true,
		"https://api.acme.com/v1": true, "https://api.acme.co": false, "https://api.acme.com/v": false,
	} {
		if got := (&tracer{targets: []string{target}}).propagates(u); got != want {
			t.Errorf("%s: %v, want %v", target, got, want)
		}
	}
}
