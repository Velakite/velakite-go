package velakite

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"strings"
)

// beginRequest starts the span of an incoming request and returns r with it
// in the context, or r and nil when it isn't traced or already has one
// (Middleware put twice around a handler).
func (t *tracer) beginRequest(r *http.Request) (*http.Request, *Span) {
	if t == nil {
		return r, nil
	}
	if s := SpanFromContext(r.Context()); s != nil && s.kind == kindServer {
		return r, nil
	}
	s := t.start(r.Context(), r.Method+" "+cleanPath(r.URL.Path), kindServer, parseTraceparent(r.Header))
	if s == nil {
		return r, nil
	}
	s.SetAttribute("http.request.method", r.Method)
	return r.WithContext(context.WithValue(r.Context(), spanKey{}, s)), s
}

// noteRoute keeps the route http.ServeMux matched for r (Go 1.23 and
// later) on the request's span, unless the program named one.
func (s *Span) noteRoute(r *http.Request) {
	if s == nil || !s.sampled || s.kind != kindServer {
		return
	}
	route := patternRoute(requestPattern(r))
	s.mu.Lock()
	defer s.mu.Unlock()
	if route != "" && s.end.IsZero() && s.text("http.route") == "" {
		s.set("http.route", route)
	}
}

// endRequest ends an incoming request's span with its status.
func (s *Span) endRequest(w *recordingWriter) {
	if s == nil || !s.sampled {
		return
	}
	if status := w.answered(); status != 0 {
		s.SetAttribute("http.response.status_code", status)
		if status >= 500 {
			s.fail(fmt.Sprintf("HTTP %d", status))
		}
	}
	s.End()
}

// recordPanic keeps a panic of the request's handler on its span.
func (s *Span) recordPanic(v any) {
	if s == nil || !s.sampled {
		return
	}
	kind := "panic"
	if err, ok := v.(error); ok {
		kind = fmt.Sprintf("%T", err)
	}
	message := fmt.Sprint(v)
	s.addError(kind, message, string(debug.Stack()))
	s.fail(message)
}

// patternRoute is the path of a ServeMux pattern: "GET acme.com/orders/{id}"
// is /orders/{id}.
func patternRoute(pattern string) string {
	i := strings.IndexByte(pattern, '/')
	if i < 0 {
		return ""
	}
	return pattern[i:]
}

// Transport traces the requests sent through base (http.DefaultTransport
// when nil) and gives each the traceparent and tracestate headers, so the
// service it reaches joins the trace:
//
//	httpClient := &http.Client{Transport: client.Transport(nil)}
//
// Make requests with the context of the work they belong to
// (http.NewRequestWithContext); one without a span in its context starts a
// trace of its own. The span ends when the answer's headers arrive. With
// tracing off it returns base.
func (c *Client) Transport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}
	if c.traces == nil {
		return base
	}
	if t, ok := base.(*tracingTransport); ok && t.tracer == c.traces {
		return t
	}
	return &tracingTransport{base: base, tracer: c.traces}
}

type tracingTransport struct {
	base   http.RoundTripper
	tracer *tracer
}

// RoundTrip sends r inside a span of its own.
func (t *tracingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL == nil {
		return t.base.RoundTrip(r)
	}
	method := r.Method
	if method == "" {
		method = http.MethodGet
	}
	s := t.tracer.start(r.Context(), method+" "+cleanPath(r.URL.Path), kindClient, nil)
	if s == nil {
		return t.base.RoundTrip(r)
	}
	defer s.End()
	if s.sampled {
		s.SetAttribute("http.request.method", method)
		s.SetAttribute("url.full", r.URL.String())
		s.SetAttribute("server.address", r.URL.Hostname())
	}
	if t.tracer.propagates(r.URL) && r.Header.Get("Traceparent") == "" {
		// A RoundTripper may not change the request it is given.
		copied := *r
		copied.Header = r.Header.Clone()
		if copied.Header == nil {
			copied.Header = http.Header{}
		}
		copied.Header.Set("Traceparent", s.traceparent())
		if state := s.tracestate(); state != "" {
			copied.Header.Set("Tracestate", state)
		}
		r = &copied
	}
	res, err := t.base.RoundTrip(r)
	if err != nil {
		s.RecordError(err)
		return res, err
	}
	s.SetAttribute("http.response.status_code", res.StatusCode)
	if res.StatusCode >= 400 {
		s.fail(fmt.Sprintf("HTTP %d", res.StatusCode))
	}
	return res, nil
}

// CloseIdleConnections passes http.Client.CloseIdleConnections on.
func (t *tracingTransport) CloseIdleConnections() {
	if c, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		c.CloseIdleConnections()
	}
}

// isAbort says whether a panic is net/http's way to abort a response.
func isAbort(v any) bool {
	err, ok := v.(error)
	return ok && errors.Is(err, http.ErrAbortHandler)
}
