package velakite

import (
	"context"
	"errors"
	"go/build"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

func get(t *testing.T, client *http.Client, url string, headers ...string) int {
	t.Helper()
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	return res.StatusCode
}

// orderRoute is the span name and route of GET /orders/{id} on this Go:
// http.ServeMux tells its pattern from Go 1.23; before, the path is the
// name, with ids replaced, and there is no route.
func orderRoute() (name string, route any) {
	if slices.Contains(build.Default.ReleaseTags, "go1.23") {
		return "GET /orders/{id}", "/orders/{id}"
	}
	return "GET /orders/:id", nil
}

func TestRequestsAcrossServices(t *testing.T) {
	name, route := orderRoute()
	c, at := tracedClient(t, Options{})
	out := &http.Client{Transport: c.Transport(nil)}
	inner := httptest.NewServer(c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })))
	defer inner.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, r *http.Request) {
		ctx, work := c.StartSpan(r.Context(), "work")
		defer work.End()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, inner.URL+"/stock/"+r.PathValue("id")+"?token=secret", nil)
		res, err := out.Do(req)
		if err != nil {
			t.Error(err)
			return
		}
		_ = res.Body.Close()
		if req.Header.Get("Traceparent") != "" {
			t.Error("the program's request was changed")
		}
	})
	outer := httptest.NewServer(c.Middleware(c.Middleware(mux)))
	defer outer.Close()

	var wg sync.WaitGroup
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			get(t, http.DefaultClient, outer.URL+"/orders/77", "traceparent", "00-"+callerTrace+"-"+callerSpan+"-01")
		}()
	}
	wg.Wait()
	outer.Close() // waits for the handlers
	inner.Close()
	spans := at.flushed(t, c)
	if len(spans) != 160 {
		t.Fatalf("%d spans, want 160", len(spans))
	}
	byID := map[string]gotSpan{}
	for _, s := range spans {
		byID[s.spanID] = s
	}
	chains := map[string]int{}
	for _, s := range spans {
		if s.name != "GET /stock/:id" || s.kind != kindServer {
			continue
		}
		call := byID[s.parentID]
		work := byID[call.parentID]
		server := byID[work.parentID]
		if call.kind != kindClient || work.name != "work" || server.name != name || server.parentID != callerSpan || s.traceID != callerTrace {
			t.Fatalf("wrong chain: %+v %+v %+v %+v", s, call, work, server)
		}
		chains[server.spanID]++
	}
	if len(chains) != 40 {
		t.Errorf("%d chains, want 40", len(chains))
	}
	server := named(t, spans, name, kindServer)
	if a := server.attributes; a["http.route"] != route || a["http.request.method"] != "GET" || a["http.response.status_code"] != int64(200) {
		t.Errorf("server attributes = %v", a)
	}
	call := named(t, spans, "GET /stock/:id", kindClient)
	if a := call.attributes; a["url.full"] != inner.URL+"/stock/77" || a["server.address"] != "127.0.0.1" || a["http.response.status_code"] != int64(200) {
		t.Errorf("client attributes = %v", a)
	}
}

func TestDroppedTraceTellsTheNextService(t *testing.T) {
	c, at := tracedClient(t, Options{})
	var seen string
	next := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { seen = r.Header.Get("Traceparent") }))
	defer next.Close()
	out := &http.Client{Transport: c.Transport(nil)}
	srv := httptest.NewServer(c.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, next.URL, nil)
		if res, err := out.Do(req); err == nil {
			_ = res.Body.Close()
		}
	})))
	defer srv.Close()
	get(t, http.DefaultClient, srv.URL, "traceparent", "00-"+callerTrace+"-"+callerSpan+"-00")
	if !strings.HasPrefix(seen, "00-"+callerTrace+"-") || !strings.HasSuffix(seen, "-00") || strings.Contains(seen, callerSpan) {
		t.Errorf("next service got %q", seen)
	}
	if n := len(at.flushed(t, c)); n != 0 {
		t.Errorf("%d spans of a dropped trace were sent", n)
	}
}

func TestRequestFailures(t *testing.T) {
	c, at := tracedClient(t, Options{DisableSessions: true})
	srv := httptest.NewServer(c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/panic":
			panic(errors.New("boom"))
		case "/abort":
			panic(http.ErrAbortHandler)
		case "/missing":
			http.NotFound(w, r)
		case "/named/x":
			SpanFromContext(r.Context()).SetAttribute("http.route", "/named/{what}")
			w.WriteHeader(http.StatusBadGateway)
		}
	})))
	defer srv.Close()
	for path, want := range map[string]int{"/panic": 500, "/missing": 404, "/named/x": 502} {
		if got := get(t, http.DefaultClient, srv.URL+path); got != want {
			t.Errorf("%s = %d, want %d", path, got, want)
		}
	}
	if res, err := http.Get(srv.URL + "/abort"); err == nil {
		_ = res.Body.Close()
		t.Error("an aborted response was answered")
	}
	srv.Close()
	spans := at.flushed(t, c)
	p := named(t, spans, "GET /panic", kindServer)
	if !p.failed || p.attributes["http.response.status_code"] != int64(500) || p.errors[0]["exception.message"] != "boom" ||
		!strings.Contains(p.errors[0]["exception.stacktrace"].(string), "traces_http_test.go") {
		t.Errorf("panic span = %+v", p)
	}
	if at.errors[0]["trace_id"] != p.traceID || at.errors[0]["span_id"] != p.spanID {
		t.Errorf("the panic's event is on trace %v", at.errors[0]["trace_id"])
	}
	if named(t, spans, "GET /missing", kindServer).failed || !named(t, spans, "GET /named/{what}", kindServer).failed {
		t.Error("404 must not fail a request, 502 must")
	}
	if _, told := named(t, spans, "GET /abort", kindServer).attributes["http.response.status_code"]; told {
		t.Error("an aborted response has a status")
	}
}

func TestTransport(t *testing.T) {
	c, at := tracedClient(t, Options{Tracing: &TracingOptions{SampleRate: 1, PropagateTo: []string{"api.acme.com"}}})
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Traceparent")+r.Header.Get("Tracestate"))
		w.WriteHeader(http.StatusTeapot)
	}))
	rt := c.Transport(nil)
	if c.Transport(rt) != rt {
		t.Error("wrapping twice wraps twice")
	}
	client := &http.Client{Transport: rt}
	get(t, client, strings.Replace(srv.URL, "http://", "http://me:secret@", 1)+"/a")
	srv.Close()
	if res, err := client.Get(srv.URL + "/down"); err == nil {
		_ = res.Body.Close()
		t.Error("a closed server answered")
	}
	if len(seen) != 1 || seen[0] != "" {
		t.Errorf("traceparent went outside PropagateTo: %q", seen)
	}
	spans := at.flushed(t, c)
	if a := named(t, spans, "GET /a", kindClient); !a.failed || a.message != "HTTP 418" || a.attributes["url.full"] != srv.URL+"/a" {
		t.Errorf("answered = %+v", a)
	}
	if d := named(t, spans, "GET /down", kindClient); !d.failed || len(d.errors) != 1 {
		t.Errorf("unanswered = %+v", d)
	}
}

// The collector fails the test when one of the SDK's own requests carries
// a traceparent.
func TestOwnRequestsAreNotTraced(t *testing.T) {
	original := http.DefaultTransport
	defer func() { http.DefaultTransport = original }()
	c, at := tracedClient(t, Options{})
	http.DefaultTransport = c.Transport(nil)
	_ = c.Track(Event{Name: "x"})
	c.CaptureMessage(context.Background(), "x", "")
	_, s := c.StartSpan(context.Background(), "only")
	s.End()
	at.flushed(t, c)
	if spans := at.flushed(t, c); len(spans) != 1 {
		t.Errorf("spans = %+v", spans)
	}
}
