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
// now (static config); later this is where Docker-discovered backends
// get added at runtime too.
func (r *Registry) Add(id, address string) {
	r.mu.Lock()
	defer r.mu.Unlock()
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

// All returns a snapshot of every registered backend, for Handler to
// pick from.
func (r *Registry) All() []Backend {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Backend, 0, len(r.backends))
	for _, b := range r.backends {
		out = append(out, *b)
	}
	return out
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
