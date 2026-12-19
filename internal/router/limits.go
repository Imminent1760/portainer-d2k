package router

import (
	"net/http"
	"strings"

	"github.com/portainer/d2k/pkg/httputils"
)

const (
	maxConcurrentRequests    = 16
	maxConcurrentStreams     = 16
	maxConcurrentServiceLogs = 4
)

// Separate long-lived streams and high-fanout service logs so they cannot
// consume every slot needed by ordinary control operations.
func limitRequests(next http.Handler) http.Handler {
	ordinary := make(chan struct{}, maxConcurrentRequests)
	streams := make(chan struct{}, maxConcurrentStreams)
	serviceLogs := make(chan struct{}, maxConcurrentServiceLogs)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := stripAPIVersion(r.URL.Path)
		slots := ordinary
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(path, "/services/") && strings.HasSuffix(path, "/logs"):
			slots = serviceLogs
		case r.Method == http.MethodGet && (path == "/events" || strings.HasPrefix(path, "/containers/") && (strings.HasSuffix(path, "/logs") || strings.HasSuffix(path, "/stats"))):
			slots = streams
		case r.Method == http.MethodPost && (strings.HasPrefix(path, "/containers/") && (strings.HasSuffix(path, "/attach") || strings.HasSuffix(path, "/wait")) || strings.HasPrefix(path, "/exec/") && strings.HasSuffix(path, "/start")):
			slots = streams
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.Header().Set("Retry-After", "1")
			httputils.WriteError(w, http.StatusTooManyRequests, "concurrent API request limit reached")
			return
		}
		next.ServeHTTP(w, r)
	})
}
