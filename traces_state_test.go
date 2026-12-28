package velakite

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// The same cases are in sdks/node/src/tracing/tracestate.test.ts.
func TestParseTracestate(t *testing.T) {
	for _, c := range []struct {
		header string
		rate   float64
		others []string
	}{
		{"velakite=r:0.1", 0.1, nil},
		{"a=1, velakite=r:1 ,t@b=x:y", 1, []string{"a=1", "t@b=x:y"}},
		{"velakite=r:1e-7", 1e-7, nil},
		{"", 0, nil},
		{"a=1", 0, []string{"a=1"}},
		{"velakite=r:0", 0, nil},
		{"velakite=r:1.01", 0, nil},
		{"velakite=r:-0.1", 0, nil},
		{"velakite=r:NaN", 0, nil},
		{"velakite=r:0x1", 0, nil},
		{"velakite=r:", 0, nil},
		{"velakite=0.1", 0, nil},
		{"velakite=r:0.1;x", 0, nil},
		{"velakite=r:0.1,velakite=r:1", 0, nil},
		{"viakite=r:0.1", 0.1, nil},
		{"a=1,viakite=r:0.2,b=2", 0.2, []string{"a=1", "b=2"}},
		{"viakite=r:0.2,velakite=r:0.5", 0.5, nil},
		{"velakite=r:9,viakite=r:0.2", 0.2, nil},
		{"viakite=r:0.1,viakite=r:1", 0, nil},
		{"A=1,b,=c,d=e=f,g=h\n,i=\u00e9,j=2", 0, []string{"g=h", "j=2"}},
	} {
		rate, others := parseTracestate(http.Header{"Tracestate": {c.header}})
		if rate != c.rate || !slices.Equal(others, c.others) {
			t.Errorf("%q = %v %q, want %v %q", c.header, rate, others, c.rate, c.others)
		}
	}
	if rate, others := parseTracestate(http.Header{"Tracestate": {"a=1", "velakite=r:0.5"}}); rate != 0.5 || len(others) != 1 {
		t.Errorf("two headers = %v %q", rate, others)
	}
}

func TestWriteTracestate(t *testing.T) {
	var many []string
	for i := range 40 {
		many = append(many, fmt.Sprintf("k%d=1", i))
	}
	long := []string{"b=" + strings.Repeat("x", 250), "c=" + strings.Repeat("x", 250)}
	for _, c := range []struct {
		span *Span
		want string
	}{
		{&Span{sampled: true, rate: 0.1, others: []string{"a=1", "b=2"}}, "velakite=r:0.1,a=1,b=2"},
		{&Span{sampled: true, rate: 1}, "velakite=r:1"},
		{&Span{sampled: true, rate: 1e-7}, "velakite=r:0.0000001"},
		{&Span{sampled: true, others: []string{"a=1"}}, "a=1"},
		{&Span{rate: 0.1, others: []string{"a=1"}}, "a=1"},
		{&Span{rate: 0.1}, ""},
		{&Span{sampled: true, rate: 0.5, others: many}, "velakite=r:0.5," + strings.Join(many[:31], ",")},
		{&Span{sampled: true, others: many}, strings.Join(many[:32], ",")},
		{&Span{sampled: true, rate: 0.5, others: long}, "velakite=r:0.5," + long[0]},
	} {
		if got := c.span.tracestate(); got != c.want {
			t.Errorf("got %q, want %q", got, c.want)
		}
	}
}

// The rate on every span is the one the trace was drawn at, whichever
// service drew it.
func TestRateBetweenServices(t *testing.T) {
	for _, rates := range [][2]float64{{0.1, 1}, {1, 0.1}} {
		first, atFirst := tracedClient(t, Options{Tracing: &TracingOptions{SampleRate: rates[0]}})
		second, atSecond := tracedClient(t, Options{Tracing: &TracingOptions{SampleRate: rates[1]}})
		srv := httptest.NewServer(second.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, s := second.StartSpan(r.Context(), "inside")
			s.End()
		})))
		client := &http.Client{Transport: first.Transport(nil)}
		const calls = 200
		for range calls {
			get(t, client, srv.URL)
		}
		srv.Close()
		out, in := atFirst.flushed(t, first), atSecond.flushed(t, second)
		if len(in) != 2*len(out) || len(out) == 0 || (rates[0] == 1 && len(out) != calls) {
			t.Errorf("%v: %d spans out, %d in", rates, len(out), len(in))
		}
		for _, s := range append(out, in...) {
			if s.attributes["velakite.sample_rate"] != rates[0] {
				t.Fatalf("%v: %s has rate %v", rates, s.name, s.attributes["velakite.sample_rate"])
			}
		}
	}
}

func TestRateOfACaller(t *testing.T) {
	for _, c := range []struct {
		state, flag string
		rate        any
		passed      string
	}{
		{"velakite=r:0.25,a=1", "01", 0.25, "velakite=r:0.25,a=1"},
		{"a=1,b=2", "01", nil, "a=1,b=2"},
		{"", "01", nil, ""},
		{"a=1,velakite=r:7", "01", nil, "a=1"},
		{"velakite=nonsense", "01", nil, ""},
		{"velakite=r:0.25,a=1", "00", "dropped", "a=1"},
	} {
		client, at := tracedClient(t, Options{})
		var passed string
		next := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { passed = r.Header.Get("Tracestate") }))
		out := &http.Client{Transport: client.Transport(nil)}
		srv := httptest.NewServer(client.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			req, _ := http.NewRequestWithContext(r.Context(), http.MethodGet, next.URL, nil)
			if res, err := out.Do(req); err == nil {
				_ = res.Body.Close()
			}
		})))
		headers := []string{"traceparent", "00-" + callerTrace + "-" + callerSpan + "-" + c.flag}
		if c.state != "" {
			headers = append(headers, "tracestate", c.state)
		}
		get(t, http.DefaultClient, srv.URL, headers...)
		srv.Close()
		next.Close()
		if passed != c.passed {
			t.Errorf("%q: passed on %q, want %q", c.state, passed, c.passed)
		}
		spans := at.flushed(t, client)
		if want := map[bool]int{true: 0, false: 2}[c.rate == "dropped"]; len(spans) != want {
			t.Errorf("%q: %d spans, want %d", c.state, len(spans), want)
		}
		for _, s := range spans {
			if s.attributes["velakite.sample_rate"] != c.rate {
				t.Errorf("%q: %s has rate %v, want %v", c.state, s.name, s.attributes["velakite.sample_rate"], c.rate)
			}
		}
	}
}
