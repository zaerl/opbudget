package httpbudget_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"

	"github.com/zaerl/opbudget"
	"github.com/zaerl/opbudget/httpbudget"
)

func ExampleTransport() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	}))
	defer srv.Close()

	// Every request made with this client is charged to "http".
	client := &http.Client{Transport: &httpbudget.Transport{Requests: "http"}}

	budget := opbudget.New(opbudget.WithLimit("http", 1))
	ctx, cancel := budget.Context(context.Background())
	defer cancel()

	for range 2 {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		resp, err := client.Do(req)
		if errors.Is(err, opbudget.ErrLimitExceeded) {
			fmt.Println("rejected before sending")
			continue
		}
		resp.Body.Close()
		fmt.Println("sent")
	}
	// Output:
	// sent
	// rejected before sending
}

func ExampleMiddleware() {
	mux := http.NewServeMux()
	mux.Handle("GET /checkout", httpbudget.Middleware(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			budget, _ := opbudget.From(r.Context())
			limit, _ := budget.Limit("http")
			fmt.Printf("budget %q allows %d HTTP calls\n", budget.Name(), limit)
		}),
		opbudget.WithLimit("http", 5),
	))

	mux.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/checkout", nil))
	// Output:
	// budget "GET /checkout" allows 5 HTTP calls
}
