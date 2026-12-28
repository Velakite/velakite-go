package velakite

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type answers struct{}

func (answers) RoundTrip(r *http.Request) (*http.Response, error) {
	_, _ = io.Copy(io.Discard, r.Body)
	return &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
}

// BenchmarkMiddleware is what the SDK adds to one request that also makes a
// span of its own: with tracing off, and at three sample rates.
func BenchmarkMiddleware(b *testing.B) {
	for _, c := range []struct {
		name    string
		tracing *TracingOptions
	}{{"off", nil}, {"dropped", &TracingOptions{SampleRate: -1}}, {"tenth", &TracingOptions{}}, {"all", &TracingOptions{SampleRate: 1}}} {
		b.Run(c.name, func(b *testing.B) {
			client, err := New(Options{SecretKey: testKey, Project: "prj_1", PublicKey: testPublicKey, Tracing: c.tracing,
				DisableSessions: true, HTTPClient: &http.Client{Transport: answers{}}, OnError: func(error) {}})
			if err != nil {
				b.Fatal(err)
			}
			mux := http.NewServeMux()
			mux.HandleFunc("GET /orders/{id}", func(_ http.ResponseWriter, r *http.Request) {
				_, s := client.StartSpan(r.Context(), "load")
				s.End()
			})
			h := client.Middleware(mux)
			r, w := httptest.NewRequest(http.MethodGet, "/orders/123?x=1", nil), httptest.NewRecorder()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h.ServeHTTP(w, r)
			}
			b.StopTimer()
			_ = client.Shutdown(context.Background())
		})
	}
}
