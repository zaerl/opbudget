package httpbudget_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zaerl/opbudget"
	"github.com/zaerl/opbudget/httpbudget"
)

// newServer returns a server that answers every request with body and counts
// the requests it received.
func newServer(t *testing.T, body string) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func get(ctx context.Context, client *http.Client, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return client.Do(req)
}

func TestTransportCountsRequests(t *testing.T) {
	srv, hits := newServer(t, "ok")
	client := &http.Client{Transport: &httpbudget.Transport{Base: srv.Client().Transport, Requests: "http"}}

	b := opbudget.New(opbudget.WithLimit("http", 2))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	for range 2 {
		resp, err := get(ctx, client, srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	if _, err := get(ctx, client, srv.URL); !errors.Is(err, opbudget.ErrLimitExceeded) {
		t.Fatalf("third request err = %v, want ErrLimitExceeded", err)
	}
	if hits.Load() != 2 || b.Used("http") != 2 {
		t.Fatalf("server hits = %d, used = %d; want 2 and 2", hits.Load(), b.Used("http"))
	}
}

func TestTransportHoldsSlotUntilBodyIsDone(t *testing.T) {
	srv, _ := newServer(t, "ok")
	client := &http.Client{Transport: &httpbudget.Transport{Base: srv.Client().Transport, Concurrency: "http"}}

	b := opbudget.New(
		opbudget.WithConcurrency("http", 1),
		opbudget.WithAcquireTimeout("http", 20*time.Millisecond),
	)
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	first, err := get(ctx, client, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if got := b.InFlight("http"); got != 1 {
		t.Fatalf("InFlight with an open body = %d, want 1", got)
	}
	if _, err := get(ctx, client, srv.URL); !errors.Is(err, opbudget.ErrConcurrencyExceeded) {
		t.Fatalf("second request err = %v, want ErrConcurrencyExceeded", err)
	}

	// Reading to EOF frees the slot, even before Close.
	if _, err := io.ReadAll(first.Body); err != nil {
		t.Fatal(err)
	}
	if got := b.InFlight("http"); got != 0 {
		t.Fatalf("InFlight after EOF = %d, want 0", got)
	}
	first.Body.Close() // releasing again is harmless

	second, err := get(ctx, client, srv.URL)
	if err != nil {
		t.Fatalf("request after release = %v", err)
	}
	second.Body.Close()
	if got := b.InFlight("http"); got != 0 {
		t.Fatalf("InFlight after Close = %d, want 0", got)
	}
}

func TestTransportReleasesSlotWhenRejected(t *testing.T) {
	srv, _ := newServer(t, "ok")
	client := &http.Client{Transport: &httpbudget.Transport{
		Base:        srv.Client().Transport,
		Requests:    "http",
		Concurrency: "http",
	}}

	b := opbudget.New(opbudget.WithLimit("http", 0), opbudget.WithConcurrency("http", 1))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	if _, err := get(ctx, client, srv.URL); !errors.Is(err, opbudget.ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if got := b.InFlight("http"); got != 0 {
		t.Fatalf("rejected request kept its slot: InFlight = %d", got)
	}
}

type trackingBody struct {
	io.Reader
	closed bool
}

func (b *trackingBody) Close() error { b.closed = true; return nil }

func TestTransportClosesRequestBodyWhenRejected(t *testing.T) {
	tr := &httpbudget.Transport{Base: http.DefaultTransport, Requests: "http"}
	b := opbudget.New(opbudget.WithLimit("http", 0))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	body := &trackingBody{Reader: strings.NewReader("payload")}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://example.invalid", body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tr.RoundTrip(req); !errors.Is(err, opbudget.ErrLimitExceeded) {
		t.Fatalf("err = %v, want ErrLimitExceeded", err)
	}
	if !body.closed {
		t.Fatal("request body was not closed")
	}
}

func TestTransportChargesBodyBytes(t *testing.T) {
	srv, _ := newServer(t, strings.Repeat("x", 100))
	client := &http.Client{Transport: &httpbudget.Transport{
		Base:        srv.Client().Transport,
		Concurrency: "http",
		Bytes:       "bytes",
	}}

	b := opbudget.New(opbudget.WithLimit("bytes", 40))
	ctx, cancel := b.Context(context.Background())
	defer cancel()

	resp, err := get(ctx, client, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if !errors.Is(err, opbudget.ErrLimitExceeded) || len(data) != 40 {
		t.Fatalf("ReadAll = %d bytes, %v; want 40, ErrLimitExceeded", len(data), err)
	}
	if got := b.InFlight("http"); got != 0 {
		t.Fatalf("InFlight after a failed read = %d, want 0", got)
	}
}

func TestTransportWithoutBudget(t *testing.T) {
	srv, hits := newServer(t, "ok")
	client := &http.Client{Transport: &httpbudget.Transport{
		Base:        srv.Client().Transport,
		Requests:    "http",
		Concurrency: "http",
		Bytes:       "bytes",
	}}

	resp, err := get(context.Background(), client, srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if data, err := io.ReadAll(resp.Body); err != nil || string(data) != "ok" || hits.Load() != 1 {
		t.Fatalf("body = %q, %v, hits = %d", data, err, hits.Load())
	}
}

func TestMiddleware(t *testing.T) {
	var (
		seen    *opbudget.Budget
		reqCtx  context.Context
		consume error
	)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCtx = r.Context()
		seen, _ = opbudget.From(r.Context())
		opbudget.Consume(r.Context(), "sql", 1)
		consume = opbudget.Consume(r.Context(), "sql", 1)
	})

	mux := http.NewServeMux()
	mux.Handle("GET /items/{id}", httpbudget.Middleware(h, opbudget.WithLimit("sql", 1)))

	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/items/42", nil)
	mux.ServeHTTP(httptest.NewRecorder(), req)

	if seen == nil {
		t.Fatal("handler saw no budget")
	}
	if seen.Name() != "GET /items/{id}" {
		t.Fatalf("Name = %q, want the route pattern", seen.Name())
	}
	if !errors.Is(consume, opbudget.ErrLimitExceeded) {
		t.Fatalf("second Consume = %v, want ErrLimitExceeded", consume)
	}
	want, _ := ctx.Deadline()
	if got, ok := seen.Deadline(); !ok || !got.Equal(want) {
		t.Fatalf("Deadline = %v, %v; want the request's %v", got, ok, want)
	}
	if reqCtx.Err() == nil {
		t.Fatal("budget context was not cancelled after the handler returned")
	}
}

func TestMiddlewareNameOption(t *testing.T) {
	var name string
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := opbudget.From(r.Context())
		name = b.Name()
	})

	mux := http.NewServeMux()
	mux.Handle("GET /", httpbudget.Middleware(h, opbudget.WithName("home")))
	mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if name != "home" {
		t.Fatalf("Name = %q, want home", name)
	}

	// Outside a mux there is no pattern, so the budget is unnamed.
	httpbudget.Middleware(h).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))
	if name != "" {
		t.Fatalf("Name = %q without a pattern, want empty", name)
	}
}
