// Package listener is the Main Listener: accepts client connections,
// asks Handler for a decision per request, forwards to the chosen
// backend, relays the response back, and reports the outcome back
// into Backend Info / Inferred Backend Check for the next decision.
package listener

import "snix/proxy/handler"

type Listener struct {
	// TODO: listen address, *handler.Handler, connect/request timeouts
}

func New(addr string, h *handler.Handler) *Listener {
	// TODO
	panic("TODO")
}

// Serve blocks in Accept().
func (l *Listener) Serve() error {
	// TODO
	panic("TODO")
}
