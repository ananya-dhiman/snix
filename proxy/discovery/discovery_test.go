package discovery

import (
	"context"
	"errors"
	"sort"
	"testing"

	"snix/proxy/backendinfo"
	"snix/proxy/registry"
)

// fakeDNS is a resolver whose answer the test sets directly.
type fakeDNS struct {
	ips []string
	err error
}

func (f *fakeDNS) lookup(context.Context, string) ([]string, error) { return f.ips, f.err }

func setup() (*DNS, *fakeDNS, *registry.Registry, *backendinfo.BackendInfo) {
	reg := registry.New()
	info := backendinfo.New()
	f := &fakeDNS{}
	d := &DNS{
		Host: "backend", Port: "8080", Reg: reg,
		Lookup: f.lookup,
		Remove: info.Remove,
	}
	return d, f, reg, info
}

func active(reg *registry.Registry) []string {
	var ids []string
	for _, b := range reg.All() {
		ids = append(ids, b.ID)
	}
	sort.Strings(ids)
	return ids
}

func eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestAddsEveryAddressWithPort(t *testing.T) {
	d, f, reg, _ := setup()
	f.ips = []string{"10.0.0.2", "10.0.0.1"}
	d.Refresh(context.Background())

	if got, want := active(reg), []string{"10.0.0.1:8080", "10.0.0.2:8080"}; !eq(got, want) {
		t.Fatalf("pool = %v, want %v", got, want)
	}
	if b, _ := reg.Get("10.0.0.1:8080"); b.Address != "10.0.0.1:8080" {
		t.Fatalf("address = %q", b.Address)
	}
}

// A backend that leaves DNS stops getting requests at once, but is only
// deleted once its in-flight request has finished.
func TestRemovedBackendDrainsBeforeDelete(t *testing.T) {
	d, f, reg, info := setup()
	f.ips = []string{"10.0.0.1", "10.0.0.2"}
	d.Refresh(context.Background())

	info.Acquire("10.0.0.2:8080") // one request in flight to it
	f.ips = []string{"10.0.0.1"}
	d.Refresh(context.Background())

	if got := active(reg); !eq(got, []string{"10.0.0.1:8080"}) {
		t.Fatalf("draining backend still in rotation: %v", got)
	}
	if _, ok := reg.Get("10.0.0.2:8080"); !ok {
		t.Fatal("deleted while a request was still in flight")
	}

	d.Refresh(context.Background()) // still in flight: must survive this pass too
	if _, ok := reg.Get("10.0.0.2:8080"); !ok {
		t.Fatal("deleted while a request was still in flight")
	}

	info.Fail("10.0.0.2:8080") // the request finishes
	d.Refresh(context.Background())
	if _, ok := reg.Get("10.0.0.2:8080"); ok {
		t.Fatal("idle draining backend was not deleted")
	}
}

// A backend drained in this pass is deleted no sooner than the next
// one, even when idle: the grace period for a request that chose it
// just before the drain.
func TestDeleteWaitsAtLeastOnePass(t *testing.T) {
	d, f, reg, _ := setup()
	f.ips = []string{"10.0.0.1", "10.0.0.2"}
	d.Refresh(context.Background())

	f.ips = []string{"10.0.0.1"}
	d.Refresh(context.Background())
	if _, ok := reg.Get("10.0.0.2:8080"); !ok {
		t.Fatal("deleted in the same pass it was drained")
	}
	d.Refresh(context.Background())
	if _, ok := reg.Get("10.0.0.2:8080"); ok {
		t.Fatal("not deleted on the next pass")
	}
}

// DNS failing, or answering with nothing, must not empty the pool.
func TestLookupFailureKeepsPool(t *testing.T) {
	for name, f2 := range map[string]fakeDNS{
		"error": {err: errors.New("SERVFAIL")},
		"empty": {ips: nil},
	} {
		t.Run(name, func(t *testing.T) {
			d, f, reg, _ := setup()
			f.ips = []string{"10.0.0.1", "10.0.0.2"}
			d.Refresh(context.Background())

			*f = f2
			d.Refresh(context.Background())
			d.Refresh(context.Background())
			if got := active(reg); len(got) != 2 {
				t.Fatalf("pool shrank to %v on a bad lookup", got)
			}
		})
	}
}

// A backend that reappears in DNS while still draining (a pod that
// flapped not-ready and back) goes back into rotation with its learned
// state, since it is the same process.
func TestRelistedWhileDrainingReturns(t *testing.T) {
	d, f, reg, info := setup()
	f.ips = []string{"10.0.0.1", "10.0.0.2"}
	d.Refresh(context.Background())
	info.Acquire("10.0.0.2:8080")

	f.ips = []string{"10.0.0.1"}
	d.Refresh(context.Background())
	f.ips = []string{"10.0.0.1", "10.0.0.2"}
	d.Refresh(context.Background())

	if got := active(reg); len(got) != 2 {
		t.Fatalf("relisted backend not back in rotation: %v", got)
	}
	if n := info.InFlight("10.0.0.2:8080"); n != 1 {
		t.Fatalf("in-flight = %d, want 1: its state should have been kept", n)
	}
}

// Remove's check-and-delete must refuse while anything is in flight,
// and a release after a successful Remove must not leave a negative
// count behind.
func TestBackendInfoRemove(t *testing.T) {
	info := backendinfo.New()
	info.Acquire("a")
	if info.Remove("a") {
		t.Fatal("removed with a request in flight")
	}
	info.Record("a", "/cheap", 0)
	if !info.Remove("a") {
		t.Fatal("refused to remove an idle backend")
	}
	if n := info.InFlight("a"); n != 0 {
		t.Fatalf("in-flight after remove = %d", n)
	}
}
