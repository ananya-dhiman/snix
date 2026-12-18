// Package registry holds the shared backend state — the Backend Registry
// in the design diagram. Backend Info writes to it (reported load),
// Inferred Backend Check writes to it (health/probation state), Proxy
// Handler (today, via Backend Info — see README's open question) reads it.
package registry

import "sync"

// Backend is one entry in the registry. Minimal for now — ID, Address,
// and Healthy are enough to get health check working; reported load
// (backendinfo.Parse) and a richer probation status join this later.
type Backend struct {
	ID      string
	Address string // host:port

	Healthy bool

	// Draining is set when discovery no longer lists this backend. A
	// draining backend gets no new requests (All leaves it out) but
	// stays registered so requests already sent to it finish cleanly;
	// discovery deletes it once nothing is in flight.
	Draining bool
}

// Registry is the shared backend state. guard: mu — protects backends.
// Stored as *Backend internally so SetHealthy/UpdateLoad can mutate a
// backend in place while holding the write lock. Get/All hand callers
// back a *copy* (Backend, not *Backend) precisely so nobody outside this
// file can read a field after the lock's released and race a concurrent
// writer — Handler only ever sees a snapshot.
type Registry struct {
	mu       sync.RWMutex
	backends map[string]*Backend
}

func New() *Registry {
	return &Registry{
		backends: make(map[string]*Backend),
	}
}

// Add registers a backend, starting it healthy. Called at startup for
// a static pool, and by discovery whenever DNS lists a new address.
//
// Adding a backend that is draining cancels the drain: DNS listed it
// again (a pod that flapped not-ready and back), and its learned
// state is still valid because it is still the same process.
func (r *Registry) Add(id, address string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok := r.backends[id]; ok {
		b.Draining = false
		return
	}
	r.backends[id] = &Backend{
		ID:      id,
		Address: address,
		Healthy: true,
	}
}

// Get returns a snapshot of one backend's current state.
func (r *Registry) Get(id string) (Backend, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	b, ok := r.backends[id]
	if !ok {
		return Backend{}, false
	}
	return *b, true
}

// All returns a snapshot of every backend in rotation, for Handler to
// pick from. Draining backends are left out, so nothing new is routed
// to them and they do not count toward the pool's size when
// DecideFallback judges how degraded it is.
func (r *Registry) All() []Backend {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Backend, 0, len(r.backends))
	for _, b := range r.backends {
		if !b.Draining {
			out = append(out, *b)
		}
	}
	return out
}

// Drain takes a backend out of rotation without forgetting it.
// Reports whether it was in rotation before.
func (r *Registry) Drain(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.backends[id]
	if !ok || b.Draining {
		return false
	}
	b.Draining = true
	return true
}

// DrainingIDs lists the backends waiting to be deleted.
func (r *Registry) DrainingIDs() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []string
	for id, b := range r.backends {
		if b.Draining {
			out = append(out, id)
		}
	}
	return out
}

// Delete forgets a backend entirely. Discovery calls it only for a
// draining backend with nothing in flight.
func (r *Registry) Delete(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.backends, id)
}

// UpdateLoad records a backend's self-reported load. Called by
// backendinfo after parsing a response.
// TODO: Backend has no load field yet (deferred — see the struct
// comment above), so there's nothing to write here until that lands.
func (r *Registry) UpdateLoad(id string, load float64) {
	// TODO
}

// SetHealthy marks a backend in or out of rotation. Called by
// healthcheck's probation state machine.
func (r *Registry) SetHealthy(id string, healthy bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok := r.backends[id]; ok {
		b.Healthy = healthy
	}
}
