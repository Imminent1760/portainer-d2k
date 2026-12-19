//go:build livek8s

package main

import (
	"os"
	"testing"
)

// This binary is built by go test -c for a disposable in-cluster acceptance
// fixture. The ordinary product build has no entry point enabling isolation.
func TestServeIsolationCandidate(t *testing.T) {
	if os.Getenv("D2K_LIVE_ISOLATION_DAEMON") != "1" {
		t.Skip("only the disposable isolation daemon fixture runs this entry point")
	}
	if os.Getenv("D2K_NAMESPACE") != "e2e-isolation-candidate" || os.Getenv("D2K_NETWORK_ISOLATION") != "true" {
		t.Fatal("refusing unexpected candidate namespace or mode")
	}
	serve(true)
}
