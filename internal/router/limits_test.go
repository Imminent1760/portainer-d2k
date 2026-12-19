package router

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestRequestLimitsKeepControlOperationsAvailable(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		limit      int
	}{
		{"stream", "/v1.52/events", maxConcurrentStreams},
		{"service logs", "/v1.52/services/web/logs", maxConcurrentServiceLogs},
		{"ordinary", "/v1.52/info", maxConcurrentRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{}, tc.limit)
			release := make(chan struct{})
			var wg sync.WaitGroup
			defer func() {
				close(release)
				wg.Wait()
			}()
			handler := limitRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == tc.path {
					entered <- struct{}{}
					<-release
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			for range tc.limit {
				wg.Go(func() {
					handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, tc.path, nil))
				})
			}
			for range tc.limit {
				select {
				case <-entered:
				case <-time.After(5 * time.Second):
					t.Fatal("requests did not enter the handler")
				}
			}
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if resp.Code != http.StatusTooManyRequests || resp.Header().Get("Retry-After") == "" {
				t.Fatalf("overflow status %d, retry %q", resp.Code, resp.Header().Get("Retry-After"))
			}
			path := "/_ping"
			if tc.name == "ordinary" {
				path = "/events"
			}
			resp = httptest.NewRecorder()
			handler.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, path, nil))
			if resp.Code != http.StatusNoContent {
				t.Fatalf("independent request pool blocked: %d", resp.Code)
			}
		})
	}
}
