// Package httpbudget charges opbudget budgets from net/http code, so outgoing
// and incoming requests are counted without calling Consume or Acquire by
// hand.
//
// Transport wraps an http.RoundTripper for outgoing requests. Middleware
// wraps an http.Handler so every incoming request gets a budget of its own.
// Both use only the public opbudget API, and both do nothing extra when the
// request's context carries no budget.
package httpbudget

import (
	"io"
	"net/http"
	"sync"

	"github.com/zaerl/opbudget"
)

// Transport is an http.RoundTripper that charges the budget carried by each
// request's context. Each field names the resource to charge; leave a field
// empty to skip that charge. The zero value charges nothing and sends requests
// through http.DefaultTransport.
//
// For every request, Transport first takes a Concurrency slot (waiting like
// opbudget.Acquire), then charges 1 to Requests, then sends the request. If
// either step fails, the request is not sent, its body is closed and the
// opbudget error is returned (http.Client wraps it in a *url.Error, which
// still matches the opbudget sentinels with errors.Is).
//
// The slot is held until the response body is read to the end or closed, so
// always close response bodies. Bytes read from the body are charged to
// Bytes (see opbudget.Reader).
type Transport struct {
	// Base sends the requests. If nil, http.DefaultTransport is used.
	Base http.RoundTripper

	// Requests is the counter charged 1 per request, such as "http".
	Requests string

	// Concurrency is the resource whose slot each request holds while in
	// flight, such as "http".
	Concurrency string

	// Bytes is the counter charged with every response body byte read, such
	// as "bytes".
	Bytes string
}

// RoundTrip implements http.RoundTripper.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()

	release := func() {}
	if t.Concurrency != "" {
		r, err := opbudget.Acquire(ctx, t.Concurrency)
		if err != nil {
			closeBody(req)
			return nil, err
		}
		release = r
	}
	if t.Requests != "" {
		if err := opbudget.Consume(ctx, t.Requests, 1); err != nil {
			release()
			closeBody(req)
			return nil, err
		}
	}

	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(req)
	if err != nil {
		release()
		return nil, err
	}

	// A 101 body is also the connection's writer; wrapping it would hide
	// that, so the slot is released at once and the body is left alone.
	if resp.StatusCode == http.StatusSwitchingProtocols || (t.Concurrency == "" && t.Bytes == "") {
		release()
		return resp, nil
	}

	tb := &trackedBody{rc: resp.Body, r: resp.Body, release: release}
	if t.Bytes != "" {
		tb.r = opbudget.Reader(ctx, resp.Body, t.Bytes)
	}
	resp.Body = tb
	return resp, nil
}

func closeBody(req *http.Request) {
	if req.Body != nil {
		req.Body.Close()
	}
}

// trackedBody releases the request's concurrency slot when the response body
// is finished: read to the end (or to an error) or closed, whichever comes
// first.
type trackedBody struct {
	rc      io.ReadCloser
	r       io.Reader
	release func()
	once    sync.Once
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil {
		b.once.Do(b.release)
	}
	return n, err
}

func (b *trackedBody) Close() error {
	b.once.Do(b.release)
	return b.rc.Close()
}

// Middleware gives every request handled by next a budget of its own, built
// with opbudget.Child from the request's context and opts. The budget adopts
// the request context's deadline, if any, and is cancelled when next returns.
//
// The budget is named after the route that matched (http.Request.Pattern), so
// wrap the handlers you register on an http.ServeMux, not the mux itself,
// whose requests have no pattern yet. A WithName in opts takes precedence.
func Middleware(next http.Handler, opts ...opbudget.Option) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		all := opts
		if r.Pattern != "" {
			all = append([]opbudget.Option{opbudget.WithName(r.Pattern)}, opts...)
		}
		ctx, cancel := opbudget.Child(r.Context(), all...)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
