package integration_test

import (
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
)

// The host, not the JSON request, supplies verified goal access and selection.
func selectionTestHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := runtimetest.PrimaryGoalContext(r.Context())
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
