package velakite

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// defaultSampleRate is the share of traces kept when SampleRate isn't set.
const defaultSampleRate = 0.1

// TracingOptions turn tracing on (Options.Tracing). The zero value keeps a
// tenth of the traces and sends traceparent with every traced request.
type TracingOptions struct {
	// SampleRate is the share of new traces kept, from 0 to 1. Default 0.1;
	// a negative value keeps none. A request whose caller sent traceparent
	// follows the caller's choice, and counts at the caller's rate when that
	// is one of our SDKs.
	SampleRate float64
	// PropagateTo lists the addresses that get the traceparent and tracestate
	// headers: the start of an address (https://api.acme.com) or a host (api.acme.com).
	// Default: every request sent through Transport.
	PropagateTo []string
}

// tracer makes a client's spans. A nil tracer makes none.
type tracer struct {
	client  *Client
	rate    float64
	targets []string
	queue   spanQueue
}

// The context keys of tracing.
type (
	spanKey    struct{} // the *Span running
	noTraceKey struct{} // set on the SDK's own requests
)

// newTracer starts tracing when the options ask for it.
func newTracer(c *Client) *tracer {
	o := c.opts.Tracing
	if o == nil {
		return nil
	}
	if c.opts.PublicKey == "" {
		c.opts.OnError(errors.New("velakite: tracing needs PublicKey (or VELAKITE_PUBLIC_KEY); no spans are made"))
		return nil
	}
	t := &tracer{client: c, rate: min(max(o.SampleRate, 0), 1), targets: append([]string(nil), o.PropagateTo...)}
	if o.SampleRate == 0 {
		t.rate = defaultSampleRate
	}
	t.queue.init()
	go t.loop()
	return t
}

// StartSpan starts a span for one step of the program's own, inside the
// span in ctx or as a new trace, and returns a context that carries it. End
// it when the step is over:
//
//	ctx, span := client.StartSpan(ctx, "resize image")
//	defer span.End()
//
// With tracing off it returns ctx and a nil *Span, whose methods do nothing.
func (c *Client) StartSpan(ctx context.Context, name string) (context.Context, *Span) {
	if ctx == nil {
		ctx = context.Background()
	}
	s := c.traces.start(ctx, name, kindInternal, nil)
	if s == nil {
		return ctx, nil
	}
	return context.WithValue(ctx, spanKey{}, s), s
}

// SpanFromContext is the span running in ctx, or nil. Inside a handler
// behind Middleware it is the request's span, so a router Middleware
// doesn't know can name its route:
//
//	velakite.SpanFromContext(r.Context()).SetAttribute("http.route", "/orders/{id}")
func SpanFromContext(ctx context.Context) *Span {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(spanKey{}).(*Span)
	return s
}

// traceIDs are the ids of the span running in ctx, for errors and log lines.
func traceIDs(ctx context.Context) (traceID, spanID string) {
	s := SpanFromContext(ctx)
	return s.TraceID(), s.SpanID()
}

// untraced marks the context of the SDK's own requests, so a program that
// puts Transport around http.DefaultTransport never traces them.
func untraced(ctx context.Context) context.Context {
	return context.WithValue(ctx, noTraceKey{}, true)
}

// start begins a span under the one in ctx, else under remote (the caller's
// span), else as a new trace, which draws whether it is kept. It returns nil
// when nothing is traced.
func (t *tracer) start(ctx context.Context, name string, kind int, remote *remoteSpan) *Span {
	if t == nil || t.queue.isClosed() || ctx.Value(noTraceKey{}) != nil {
		return nil
	}
	now := time.Now()
	s := &Span{tracer: t, kind: kind, name: name, origin: now, start: now, spanID: newSpanID()}
	switch parent := SpanFromContext(ctx); {
	case parent != nil:
		s.traceID, s.parentID, s.sampled = parent.traceID, parent.spanID, parent.sampled
		s.rate, s.others = parent.rate, parent.others
		// The parent's clock, moved on by monotonic time, keeps a child
		// inside its parent when the wall clock is set in between.
		s.origin = parent.origin
		s.start = parent.origin.Add(now.Sub(parent.origin))
	case remote != nil:
		s.traceID, s.parentID, s.sampled = remote.traceID, remote.spanID, remote.sampled
		s.rate, s.others = remote.rate, remote.others
	default:
		s.traceID, s.sampled, s.rate = newTraceID(), rand.Float64() < t.rate, t.rate
	}
	// The rate the trace was drawn at, wherever that was, so every span
	// counts for the traces dropped there. A caller that didn't say counts once.
	if s.sampled && s.rate > 0 {
		s.SetAttribute("velakite.sample_rate", s.rate)
	}
	return s
}

// propagates says whether a request to u carries traceparent and tracestate.
func (t *tracer) propagates(u *url.URL) bool {
	if len(t.targets) == 0 {
		return true
	}
	address := u.String()
	for _, target := range t.targets {
		if !strings.Contains(target, "://") {
			if u.Host == target || u.Hostname() == target {
				return true
			}
			continue
		}
		rest, ok := strings.CutPrefix(address, target)
		if ok && (rest == "" || strings.HasSuffix(target, "/") || strings.ContainsRune("/?#:", rune(rest[0]))) {
			return true
		}
	}
	return false
}

// remoteSpan is a caller's span, read from its traceparent and tracestate.
type remoteSpan struct {
	traceID, spanID string
	sampled         bool
	rate            float64  // 0 when it isn't known
	others          []string // other vendors' tracestate members, passed on
}

var traceparentPattern = regexp.MustCompile(`^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$`)

// parseTraceparent reads a W3C traceparent header, or nil when it is
// missing, sent twice or wrong, and tracestate with it. A later version is
// read as version 00.
func parseTraceparent(h http.Header) *remoteSpan {
	values := h.Values("Traceparent")
	if len(values) != 1 {
		return nil
	}
	m := traceparentPattern.FindStringSubmatch(strings.TrimSpace(values[0]))
	if m == nil || m[1] == "ff" || (m[1] == "00" && m[5] != "") ||
		strings.Trim(m[2], "0") == "" || strings.Trim(m[3], "0") == "" {
		return nil
	}
	flags, _ := hex.DecodeString(m[4])
	rate, others := parseTracestate(h)
	return &remoteSpan{traceID: m[2], spanID: m[3], sampled: flags[0]&1 == 1, rate: rate, others: others}
}

// traceparent writes the header a request made inside s carries.
func (s *Span) traceparent() string {
	flag := "00"
	if s.sampled {
		flag = "01"
	}
	return fmt.Sprintf("00-%s-%s-%s", s.traceID, s.spanID, flag)
}

func newTraceID() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], rand.Uint64())
	binary.BigEndian.PutUint64(b[8:], rand.Uint64()|1) // never all zero
	return hex.EncodeToString(b[:])
}

func newSpanID() string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], rand.Uint64()|1)
	return hex.EncodeToString(b[:])
}
