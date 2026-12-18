// Package discovery keeps the backend pool in step with DNS.
//
// One name, many addresses: a Kubernetes headless Service (and a
// scaled Docker Compose service) resolves to the IP of every ready
// instance behind it. Polling that name is the whole mechanism, so
// snix needs no Kubernetes API access, no client library and no
// permissions — only a resolver, which every environment has.
//
// Each refresh compares the answer with the registry:
//
//	new address     -> Add      a cold start, no learned state
//	missing address -> Drain    no new requests; in-flight ones finish
//	draining, idle  -> Delete   state forgotten everywhere
//
// A backend's ID is its "ip:port". A restarted pod comes back on a new
// IP, so it is a new backend with no history, which is correct: what
// snix learned about the old process says nothing reliable about the
// new one.
//
// A failed lookup or an empty answer changes nothing. A DNS hiccup
// must not empty the pool and turn every request into a 503; scaling
// to zero is a deliberate operator act, not a case to optimise for.
package discovery

import (
	"context"
	"log"
	"net"
	"sort"
	"strings"
	"time"

	"snix/proxy/registry"
)

// DNS polls one name and reconciles the registry against its answer.
// Set every field before Run; none may change afterwards.
type DNS struct {
	Host     string        // the name to resolve, e.g. "backend" or "backend.default.svc.cluster.local"
	Port     string        // the port every address serves on; DNS A records carry no port
	Interval time.Duration // how often to resolve

	Reg *registry.Registry

	// Lookup resolves Host to IP addresses. net.DefaultResolver's
	// LookupHost when nil; tests substitute a fake.
	Lookup func(ctx context.Context, host string) ([]string, error)

	// Remove forgets a draining backend everywhere outside the
	// registry, and reports whether it could: false means requests are
	// still in flight, so try again next refresh. Wired in main to
	// backendinfo first, because backendinfo is the one that knows the
	// in-flight count and makes the check-and-delete atomic.
	Remove func(id string) bool

	lastErr string // last failure logged, so a long outage logs once, not every tick
}

// Run resolves once, synchronously, so the first requests have a pool,
// then keeps refreshing every Interval until ctx is done.
func (d *DNS) Run(ctx context.Context) {
	if d.Lookup == nil {
		d.Lookup = net.DefaultResolver.LookupHost
	}
	d.Refresh(ctx)
	go func() {
		t := time.NewTicker(d.Interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				d.Refresh(ctx)
			}
		}
	}()
}

// Refresh is one reconcile pass.
//
// Draining backends are reaped *before* new ones are drained, so a
// backend drained this pass is deleted at the earliest on the next
// one. That gap is the grace period for a request that called Decide
// just before the drain and has not taken its in-flight slot yet: by
// the next pass it has either taken the slot, and Remove waits for it,
// or finished.
func (d *DNS) Refresh(ctx context.Context) {
	d.reap()

	lctx, cancel := context.WithTimeout(ctx, d.timeout())
	ips, err := d.Lookup(lctx, d.Host)
	cancel()
	if err == nil && len(ips) == 0 {
		err = errEmpty
	}
	if err != nil {
		if msg := err.Error(); msg != d.lastErr {
			log.Printf("discovery: lookup %s failed, keeping the current pool: %v", d.Host, err)
			d.lastErr = msg
		}
		return
	}
	if d.lastErr != "" {
		log.Printf("discovery: lookup %s working again", d.Host)
		d.lastErr = ""
	}

	want := make(map[string]bool, len(ips))
	for _, ip := range ips {
		want[net.JoinHostPort(ip, d.Port)] = true
	}

	have := make(map[string]bool)
	for _, b := range d.Reg.All() {
		have[b.ID] = true
	}
	draining := make(map[string]bool)
	for _, id := range d.Reg.DrainingIDs() {
		draining[id] = true
	}

	var added, drained []string
	for id := range want {
		if !have[id] {
			d.Reg.Add(id, id) // also cancels a drain, if it was draining
			added = append(added, id)
		}
	}
	for id := range have {
		if !want[id] && d.Reg.Drain(id) {
			drained = append(drained, id)
		}
	}
	for _, id := range sorted(added) {
		if draining[id] {
			log.Printf("discovery: %s listed again, back in rotation", id)
		} else {
			log.Printf("discovery: + %s", id)
		}
	}
	for _, id := range sorted(drained) {
		log.Printf("discovery: - %s (draining)", id)
	}
	if len(added)+len(drained) > 0 {
		log.Printf("discovery: pool is %s", strings.Join(sorted(keys(want)), " "))
	}
}

// reap deletes every draining backend with nothing in flight.
func (d *DNS) reap() {
	for _, id := range d.Reg.DrainingIDs() {
		if d.Remove != nil && !d.Remove(id) {
			continue // still serving requests; next pass
		}
		d.Reg.Delete(id)
		log.Printf("discovery: %s removed", id)
	}
}

// timeout bounds one lookup so a hung resolver cannot stall the loop
// past its next tick.
func (d *DNS) timeout() time.Duration {
	if d.Interval < 2*time.Second {
		return d.Interval
	}
	return 2 * time.Second
}

type emptyErr struct{}

func (emptyErr) Error() string { return "no addresses" }

var errEmpty error = emptyErr{}

func keys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func sorted(s []string) []string {
	sort.Strings(s)
	return s
}
