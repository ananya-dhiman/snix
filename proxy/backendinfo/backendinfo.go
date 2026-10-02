// Package backendinfo is the Backend Info component: it reads the
// backend's self-reported load off each response (your angle — see
// the N6 research: gRPC ORCA, HAProxy agent-check) and writes it into
// the Registry. It also feeds raw latency samples to Inferred Backend
// Check.
package backendinfo

import (
	"net/http"
	"time"

	"snix/proxy/registry"
)

type BackendInfo struct {
	// TODO: reference to *registry.Registry
	// TODO: reference to whatever Inferred Backend Check needs samples delivered to
}

func New(reg *registry.Registry) *BackendInfo {
	// TODO
	panic("TODO")
}

// Parse extracts the backend-reported load from a response (decide
// your wire format: a header, a trailer, ORCA-style) and writes it
// into the Registry via UpdateLoad.
func (b *BackendInfo) Parse(backendID string, resp *http.Response) {
	// TODO
}

// Sample hands a completed request's latency to Inferred Backend
// Check.
func (b *BackendInfo) Sample(backendID string, latency time.Duration) {
	// TODO
}
