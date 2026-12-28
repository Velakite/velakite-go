# velakite-go

Velakite Analytics for Go servers: send purchases, signups and webhooks from your server with a secret key. Events are batched, sent in the background and retried, so none are lost to a passing network error. No dependencies beyond the standard library; Go 1.22 or later.

```go
import "github.com/velakite/velakite-go"
```

## Set up

Create a secret key with the `analytics.send` scope in **Settings → API keys**, and copy your project's id (`prj_…`).

```go
client, err := velakite.New(velakite.Options{
	SecretKey: os.Getenv("VELAKITE_SECRET_KEY"),
	Project:   "prj_…",
})
if err != nil {
	log.Fatal(err) // a wrong key or project
}
defer client.Shutdown(context.Background())
```

`Client` is safe to share between goroutines; make one for the program.

## Track an event

```go
client.Track(velakite.Event{
	Name:   "Purchase",
	UserID: "u_123",
	Props:  velakite.Props{"revenue": 49, "currency": "USD", "plan": "pro"},
})
```

Pass the visitor's address and user agent from the incoming request to tell visitors apart and to get their device and browser. They are hashed and dropped, never stored:

```go
client.Track(velakite.Event{
	Name:      "Signup",
	UserID:    user.ID,
	IP:        clientIP(r),
	UserAgent: r.UserAgent(),
})
```

Without them, an event with a `UserID` counts that user as one visitor for the day. Events from a server have no location.

## Identify a user

```go
client.Identify(velakite.Identify{UserID: "u_123", Traits: velakite.Props{"plan": "pro"}})
```

## Send before exit

Events go when 20 are waiting, every 10 seconds, and on `Flush`. Call `Shutdown` before the program exits, or the events still waiting are lost. In a short-lived job, call `client.Flush(ctx)` before it ends.

## Logs

Send log lines to Velakite Logs with the project's **public** key (`pk_live_…`, Settings → API keys):

```go
logs, err := velakite.NewLogs(os.Getenv("VELAKITE_PUBLIC_KEY"), velakite.WithService("api"))
if err != nil {
	log.Fatal(err)
}
defer logs.Close(context.Background())

logs.Info(ctx, "order paid", "order_id", 42, "user.id", "u_123")
logs.With("request_id", "r_1").Error(ctx, "payment failed", "err", err)

// Or send every log/slog call:
slog.SetDefault(slog.New(logs.Handler(&slog.HandlerOptions{AddSource: true})))
```

Lines go in batches (100 lines or every 2 seconds, gzipped over 8 KB) and failed requests are tried again. `Fatal` logs at level fatal and does not exit. Options: `WithService`, `WithEnvironment`, `WithRelease`, `WithHost`, `WithMinLevel`, `WithFlushAt`, `WithFlushInterval`, `WithMaxQueue`, `WithTraceContext`, `WithLogsEndpoint`, `WithLogsHTTPClient`, `WithLogsErrorHandler`.

## Tracing

Follow a request through your services in Velakite Traces. Turn it on with the project's public key (`PublicKey` or `VELAKITE_PUBLIC_KEY`):

```go
client, err := velakite.New(velakite.Options{
	SecretKey: os.Getenv("VELAKITE_SECRET_KEY"),
	PublicKey: os.Getenv("VELAKITE_PUBLIC_KEY"),
	Project:   "prj_…",
	Service:   "api",
	Tracing:   &velakite.TracingOptions{SampleRate: 0.2}, // the default is 0.1
})

// Requests in, named after the http.ServeMux pattern (Go 1.23 or later).
http.ListenAndServe(":8080", client.Middleware(mux))

// Requests out. Each gets the traceparent and tracestate headers, so the next service joins the trace.
httpClient := &http.Client{Transport: client.Transport(nil)}
req, _ := http.NewRequestWithContext(ctx, "GET", "https://api.acme.com/stock", nil)
res, err := httpClient.Do(req)

// Queries: OpenDB is sql.Open, traced.
db, err := client.OpenDB("pgx", os.Getenv("DATABASE_URL"))
rows, err := db.QueryContext(ctx, "SELECT id FROM orders WHERE user_id = $1", userID)

// Anything else.
ctx, span := client.StartSpan(ctx, "resize image")
defer span.End()
span.SetAttribute("image.bytes", len(data))
span.RecordError(err) // marks the span as failed; nil does nothing
```

Pass the request's context along (`r.Context()`): it carries the span. A query whose context has no span isn't traced; a request out without one starts a trace of its own. Requests out are timed until the answer's headers arrive.

- **Other routers:** without a pattern the path is the name, with numbers and ids replaced. Name the route yourself with `velakite.SpanFromContext(r.Context()).SetAttribute("http.route", "/orders/{id}")`.
- **Your own `sql.OpenDB`** or registered driver: `client.WrapConnector(connector, "postgresql")`, `client.WrapDriver(d, "postgresql")`. Inside `sql.Conn.Raw` the driver's own connection is behind `Unwrap() driver.Conn`.
- **Errors and log lines** given a context with a span carry its trace and span ids.
- **Privacy:** strings and numbers in statements become `?`, arguments are never read, and queries, names and passwords are cut from addresses, before anything is sent.
- **`SampleRate`** is the share of new traces kept, from 0 to 1; a negative value keeps none. A request that comes with `traceparent` follows its caller. The caller's rate comes along in `tracestate`, so counts stay right when services use different rates.
- **`PropagateTo`** sends `traceparent` and `tracestate` only to these: the start of an address (`https://api.acme.com`) or a host (`api.acme.com`).

Spans go when 100 wait, every `FlushInterval`, and on `Flush` and `Shutdown`. At most 1,000 are held while the network is down; newer ones are dropped.

## Release health (sessions)

With a public key (`PublicKey` or `VELAKITE_PUBLIC_KEY`), `client.Middleware` counts every request it serves so Velakite Errors can work out the crash-free rate per release:

```go
http.ListenAndServe(":8080", client.Middleware(mux))
```

Each request counts once, in the minute it ended: **crashed** when it panicked, **errored** when `CaptureError` was called with its context (`client.CaptureError(r.Context(), err)`) or with `velakite.WithRequest(r)`, else healthy. The counts go once a minute to the errors address plus `/sessions`, on `Flush` (the minutes that are over) and on `Shutdown` (all of them). Only counts are sent, nothing about the request itself. Turn it off with `DisableSessions: true`.

## Options

| Field | Default | Does |
|---|---|---|
| `SecretKey` | required | A secret key, `sk_live_…` or `sk_test_…`, with the `analytics.send` scope |
| `Project` | required | The project's id, `prj_…` |
| `Endpoint` | your region | Send to another address, such as a proxy |
| `FlushAt` | `20` | Send once this many events wait (at most 100) |
| `FlushInterval` | `10s` | Send what waits this often; negative turns it off |
| `MaxRetries` | `3` | Tries again after a network error, a timeout, `429` or `5xx`; negative turns it off |
| `Timeout` | `10s` | How long one request may take |
| `MaxQueueSize` | `10000` | The most events that may wait; `Track` answers `ErrQueueFull` past it |
| `OnError` | the standard logger | Hears about events the background sender couldn't send |
| `HTTPClient` | a client with `Timeout` | Sends the requests |
| `Debug` | `false` | Log every request and answer |
| `DisableSessions` | `false` | `true` stops `Middleware` counting requests for release health |
| `Tracing` | `nil` | Make spans for Velakite Traces (see above) |
| `TracesEndpoint` | your region | Send spans to another address |
| `Service` | `VELAKITE_SERVICE`, `OTEL_SERVICE_NAME`, the program's name | The service's name on spans |

## Moving from viakite-go

Velakite was called Viakite. Run `go get github.com/velakite/velakite-go`, change the import path from `github.com/viakite/viakite-go`, and the package name from `viakite` to `velakite`. Your keys, the options and the functions stay the same.

The environment variables the SDK reads itself (`VELAKITE_PUBLIC_KEY`, `VELAKITE_SERVICE`, `VELAKITE_ENVIRONMENT`, `VELAKITE_RELEASE`, `VELAKITE_ENV`) still work under their `VIAKITE_…` names; the new name wins when both are set. Traces started by a service still on `viakite-go` keep their sample rate here.
