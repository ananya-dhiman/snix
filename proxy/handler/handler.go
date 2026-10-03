// Package handler is the Proxy Handler: given a request and the
// current backend state, produces the routing decision. This is where
// the LB signal-source decision (backend-reported load vs
// proxy-inferred latency) actually gets used — resolve the README's
// open question (does Handler read Registry directly, or only via
// Backend Info?) before filling this in.
package handler
import (
	"errors"
    "net/http"
    "sync"

    "snix/proxy/registry"

)
type Handler struct {
	// TODO: reference to whatever Handler reads from (Registry directly)
	reg *registry.Registry
	mu sync.Mutex
	next int 
}

func New(reg *registry.Registry) *Handler {
		return &Handler{reg:reg}
}

// Decide returns the chosen backend id for this request.
func (h *Handler) Decide(req *http.Request) (registry.Backend, error) {
	backends:= h.reg.All()
	
	out := make([]registry.Backend,0,len(backends))
	for _,x:=range backends{
		if(x.Healthy){
			out=append(out,x)
		}
	}
	if(len(out)==0){
		return registry.Backend{}, errors.New("No healthy backends")

	}
	h.mu.Lock()
	defer h.mu.Unlock()
	index:=h.next %len(out)
	h.next++
	
	return out[index],nil

	
}
