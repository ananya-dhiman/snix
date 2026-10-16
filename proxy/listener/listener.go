// Package listener is the Main Listener: accepts client connections,
// asks Handler for a decision per request, forwards to the chosen
// backend, relays the response back.
package listener

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"time"

	"snix/proxy/backendinfo"
	"snix/proxy/handler"
	"snix/proxy/healthcheck"
)

type Listener struct {
	addr string
	h    *handler.Handler
	info *backendinfo.BackendInfo
	hc   *healthcheck.Check

	transport      *http.Transport
	requestTimeout time.Duration
}

func New(addr string, h *handler.Handler, info *backendinfo.BackendInfo, hc *healthcheck.Check) *Listener {
	connectTimeout := 2 * time.Second
	return &Listener{
		addr: addr,
		h:    h,
		info: info,
		hc:   hc,
		transport: &http.Transport{
			DialContext: (&net.Dialer{
				Timeout: connectTimeout,
			}).DialContext,
		},
		requestTimeout: 5 * time.Second,
	}
}

// ServeHTTP handles one client request: ask Handler for a decision,
// forward to the chosen backend, relay the response back.
func (l *Listener) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	backend, err := l.h.Decide(r)
	if err != nil {
		// Failure mode: all backends down.
		http.Error(w, "no healthy backend available", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), l.requestTimeout)
	defer cancel()

	outReq := r.Clone(ctx)
	outReq.URL.Scheme = "http"
	outReq.URL.Host = backend.Address
	outReq.RequestURI = "" // required when reusing an inbound request as an outbound one

	l.info.Start(backend.ID)
	start := time.Now()
	resp, err := l.transport.RoundTrip(outReq)
	latency := time.Since(start)

	if err != nil {
		// Failure mode: backend dies mid-request / connect or request timeout fires.
		// A fast failure must not read as a fast, healthy response —
		// Fail() drops the in-flight count without touching the
		// latency estimate that Record() would have fed.
		l.info.Fail(backend.ID)
		l.hc.Observe(backend.ID, latency, err)
		http.Error(w, "backend unreachable", http.StatusBadGateway)
		return
	}

	// A 502/503/504 is a successful connection carrying bad news —
	// err is nil here even though the backend is failing. Without
	// this check, a backend erroring on every request would never
	// trip probation, since Observe only ever saw err == nil.
	backendFailed := resp.StatusCode == http.StatusBadGateway ||
		resp.StatusCode == http.StatusServiceUnavailable ||
		resp.StatusCode == http.StatusGatewayTimeout
	if backendFailed {
		l.info.Fail(backend.ID)
		l.hc.Observe(backend.ID, latency, fmt.Errorf("backend returned %d", resp.StatusCode))
	} else {
		l.info.Record(backend.ID, r.URL.Path, latency)
		l.hc.Observe(backend.ID, latency, nil)
	}
	defer resp.Body.Close()

	for k, vv := range resp.Header {
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

// Serve blocks in Accept() — http.Server's own accept loop.
func (l *Listener) Serve() error {
	srv := &http.Server{
		Addr:    l.addr,
		Handler: l,
	}
	log.Printf("listening on %s", l.addr)
	return srv.ListenAndServe()
}
