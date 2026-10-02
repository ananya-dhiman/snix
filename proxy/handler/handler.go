// Package handler is the Proxy Handler: given a request and the
// current backend state, produces the routing decision. This is where
// the LB signal-source decision (backend-reported load vs
// proxy-inferred latency) actually gets used — resolve the README's
// open question (does Handler read Registry directly, or only via
// Backend Info?) before filling this in.
package handler

import "net/http"

type Handler struct {
	// TODO: reference to whatever Handler reads from (Registry directly,
	// or Backend Info + Inferred Backend Check as drawn)
}

func New() *Handler {
	// TODO
	panic("TODO")
}

// Decide returns the chosen backend id for this request.
func (h *Handler) Decide(req *http.Request) (string, error) {
	// TODO
	panic("TODO")
}
