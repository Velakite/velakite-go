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
	"strconv"
	"sync"
	"time"
)

// The limits of sending spans.
const (
	maxSpans      = 1000      // held at most, waiting and on their way together
	spansFlushAt  = 100       // sent once this many wait
	maxSpanBatch  = 500       // in one request at most
	maxSpansBytes = 900 << 10 // of JSON in one request, before gzip
)

// spanQueue holds the ended spans until they are sent. It has its own
// goroutine, so spans and events never wait for each other.
type spanQueue struct {
	mu      sync.Mutex
	spans   []*Span
	onWire  int
	dropped int
	closed  bool

	wake    chan struct{}
	sending chan struct{} // holds one token: one batch on the wire at a time
}

func (q *spanQueue) init() {
	q.wake = make(chan struct{}, 1)
	q.sending = make(chan struct{}, 1)
}

func (q *spanQueue) isClosed() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}

// close takes no more spans; flush still sends what waits.
func (t *tracer) close() {
	if t == nil {
		return
	}
	t.queue.mu.Lock()
	t.queue.closed = true
	t.queue.mu.Unlock()
}

// add queues an ended span, or drops and counts it when 1,000 are held.
func (t *tracer) add(s *Span) {
	q := &t.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	switch {
	case q.closed:
		return
	case len(q.spans)+q.onWire >= maxSpans:
		q.dropped++
		return
	}
	q.spans = append(q.spans, s)
	if len(q.spans) >= spansFlushAt {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

// loop sends in the background: when 100 spans wait and every
// FlushInterval, until Shutdown. Failures go to OnError.
func (t *tracer) loop() {
	c := t.client
	var tick <-chan time.Time
	if c.opts.FlushInterval > 0 {
		ticker := time.NewTicker(c.opts.FlushInterval)
		defer ticker.Stop()
		tick = ticker.C
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for {
		select {
		case <-c.stop:
			return
		case <-t.queue.wake:
		case <-tick:
		}
		if err := t.flush(ctx); err != nil {
			c.opts.OnError(err)
		}
	}
}

// flush sends every span waiting now and returns the failures, joined.
func (t *tracer) flush(ctx context.Context) error {
	if t == nil {
		return nil
	}
	select {
	case t.queue.sending <- struct{}{}:
		defer func() { <-t.queue.sending }()
	case <-ctx.Done():
		return fmt.Errorf("velakite: spans not sent: %w", ctx.Err())
	}
	var errs []error
	for {
		batch, dropped := t.next()
		if dropped > 0 {
			errs = append(errs, fmt.Errorf("velakite: %d span(s) dropped: %d were already waiting", dropped, maxSpans))
		}
		if len(batch) == 0 {
			return errors.Join(errs...)
		}
		if err := t.send(ctx, batch); err != nil {
			errs = append(errs, err)
		}
	}
}

// next takes the next batch off the queue, already as JSON, and the number
// of spans dropped since it last answered.
func (t *tracer) next() ([]json.RawMessage, int) {
	q := &t.queue
	q.mu.Lock()
	n := min(len(q.spans), maxSpanBatch)
	taken := q.spans[:n:n]
	q.spans = q.spans[n:]
	q.onWire = n
	dropped := q.dropped
	q.dropped = 0
	q.mu.Unlock()

	// Encoding happens outside the lock, so it never holds up a request.
	var batch []json.RawMessage
	size, used := 0, 0
	for _, s := range taken {
		b, err := json.Marshal(encodeSpan(s))
		if err == nil && len(batch) > 0 && size+len(b) > maxSpansBytes {
			break
		}
		used++
		if err == nil {
			size += len(b) + 1
			batch = append(batch, b)
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if used < n {
		q.spans = append(append([]*Span(nil), taken[used:]...), q.spans...)
	}
	q.onWire = len(batch)
	return batch, dropped
}

// send posts one batch, trying again after a network error, 429 and 5xx as
// events do. Spans keep their ids, so a batch that arrived twice reads as one.
func (t *tracer) send(ctx context.Context, batch []json.RawMessage) error {
	c := t.client
	defer func() {
		t.queue.mu.Lock()
		t.queue.onWire = 0
		t.queue.mu.Unlock()
	}()
	body, err := t.body(batch)
	if err != nil {
		return &SpansError{Message: err.Error(), Spans: len(batch)}
	}
	var last *SpansError
	for attempt := 0; attempt <= c.opts.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := c.sleep(ctx, backoff(attempt, last.retryAfter)); err != nil {
				return &SpansError{Message: err.Error(), Spans: len(batch)}
			}
		}
		last = t.post(ctx, body, len(batch))
		if last == nil {
			return nil
		}
		if last.Status != 0 && !retryable(last.Status) {
			return last
		}
	}
	return last
}

// SpansError is a request of spans that failed for good: they are dropped.
type SpansError struct {
	// Status is the HTTP status, or 0 when the request never got an answer.
	Status int
	// Message says what went wrong.
	Message string
	// Spans is how many spans were in the request.
	Spans int

	retryAfter time.Duration
}

func (e *SpansError) Error() string {
	if e.Status == 0 {
		return fmt.Sprintf("velakite: %d span(s) not sent: %s", e.Spans, e.Message)
	}
	return fmt.Sprintf("velakite: %d span(s) not sent: %d %s", e.Spans, e.Status, e.Message)
}

// body writes the spans as a gzipped ExportTraceServiceRequest.
func (t *tracer) body(batch []json.RawMessage) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if err := json.NewEncoder(zw).Encode(t.request(batch)); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// post makes one try.
func (t *tracer) post(ctx context.Context, body []byte, spans int) *SpansError {
	o := &t.client.opts
	req, err := http.NewRequestWithContext(untraced(ctx), http.MethodPost, o.TracesEndpoint, bytes.NewReader(body))
	if err != nil {
		return &SpansError{Message: err.Error(), Spans: spans}
	}
	req.Header.Set("Authorization", "Bearer "+o.PublicKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("User-Agent", "velakite-go/"+Version)
	res, err := o.HTTPClient.Do(req)
	if err != nil {
		t.client.debugf("could not reach Velakite: %v", err)
		return &SpansError{Message: "could not reach Velakite: " + err.Error(), Spans: spans}
	}
	defer func() { _ = res.Body.Close() }()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	t.client.debugf("spans: %d %s", res.StatusCode, answer)
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		return nil
	}
	e := &SpansError{Status: res.StatusCode, Spans: spans, Message: http.StatusText(res.StatusCode)}
	var shape struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(answer, &shape) == nil && shape.Error.Code != "" {
		e.Message = shape.Error.Code + " " + shape.Error.Message
	}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.retryAfter = time.Duration(s) * time.Second
	}
	return e
}
