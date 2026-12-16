package healthcheck

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"snix/proxy/registry"
)

var boom = errors.New("boom")

// newCheck returns a Check over one backend, b1, at addr.
func newCheck(addr string) *Check {
	reg := registry.New()
	reg.Add("b1", addr)
	return New(reg)
}

// kill drives b1 healthy -> probation -> dead through real-request
// failures, the only way into dead.
func kill(t *testing.T, c *Check) {
	t.Helper()
	for i := 0; i < 3+20; i++ {
		c.Observe("b1", 0, boom)
	}
	if got := c.State("b1"); got != "dead" {
		t.Fatalf("state after 23 errors = %q, want dead", got)
	}
}

// expireCooldown pretends b1 died longer ago than the cooldown.
func expireCooldown(c *Check) {
	c.mu.Lock()
	c.backends["b1"].lastTransition = time.Now().Add(-cooldown - time.Second)
	c.mu.Unlock()
}

func backend(status int) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(status)
	}))
}

func addr(s *httptest.Server) string { return strings.TrimPrefix(s.URL, "http://") }

func probeWith(s *httptest.Server) func(string) bool {
	client := &http.Client{Timeout: time.Second}
	return func(a string) bool { return httpProbe(client, a, "/") }
}

// Bug 1, 16 Dec 2026: a request sent before the death that succeeds
// after it must not resurrect the backend, nor touch its cooldown.
func TestLateSuccessWhileDeadIsIgnored(t *testing.T) {
	c := newCheck("localhost:1")
	kill(t, c)
	c.mu.Lock()
	before := c.backends["b1"].lastTransition
	c.mu.Unlock()

	c.Observe("b1", 0, nil)  // late success
	c.Observe("b1", 0, boom) // late failure

	if c.Healthy("b1") {
		t.Fatal("a late success resurrected a dead backend")
	}
	c.mu.Lock()
	after := c.backends["b1"].lastTransition
	c.mu.Unlock()
	if !after.Equal(before) {
		t.Fatal("a late result restarted the cooldown")
	}
}

// A dead backend gets no real traffic, even after its cooldown: the
// probe decides, not a client's request.
func TestDeadStaysOutAfterCooldown(t *testing.T) {
	c := newCheck("localhost:1")
	kill(t, c)
	expireCooldown(c)
	if c.Healthy("b1") {
		t.Fatal("dead backend eligible for traffic after cooldown")
	}
	if c.Stable("b1") {
		t.Fatal("dead backend reported stable")
	}
}

// No probe before the cooldown; exactly one once it has elapsed, and
// State reports half_open while it is in flight.
func TestProbeScheduling(t *testing.T) {
	c := newCheck("localhost:1")
	kill(t, c)
	if due := c.dueForProbe(); len(due) != 0 {
		t.Fatalf("probe due before cooldown: %v", due)
	}
	expireCooldown(c)
	if due := c.dueForProbe(); len(due) != 1 || due[0] != "b1" {
		t.Fatalf("due after cooldown = %v, want [b1]", due)
	}
	if got := c.State("b1"); got != "half_open" {
		t.Fatalf("state with probe in flight = %q, want half_open", got)
	}
	if due := c.dueForProbe(); len(due) != 0 {
		t.Fatalf("second probe scheduled while one is in flight: %v", due)
	}
}

// A successful probe recovers the backend, and OnRecover fires exactly
// once, without c.mu held (the hook calls back into the Check, which
// would deadlock otherwise).
func TestProbeSuccessRecoversOnce(t *testing.T) {
	srv := backend(http.StatusOK)
	defer srv.Close()
	c := newCheck(addr(srv))

	var calls []string
	c.OnRecover = func(id string) {
		_ = c.Stable(id) // takes c.mu: deadlocks if called under it
		calls = append(calls, id)
	}

	kill(t, c)
	if len(calls) != 0 {
		t.Fatalf("OnRecover fired while dying: %v", calls)
	}
	expireCooldown(c)
	for _, id := range c.dueForProbe() {
		c.runProbe(id, probeWith(srv))
	}
	c.Observe("b1", 0, nil) // healthy again: must not fire a second time

	if len(calls) != 1 || calls[0] != "b1" {
		t.Fatalf("OnRecover calls = %v, want exactly [b1]", calls)
	}
	if !c.Stable("b1") || !c.Healthy("b1") {
		t.Fatal("backend not healthy after a successful probe")
	}
}

// A failed probe leaves the backend dead and restarts the cooldown, so
// the next probe waits a full cooldown again.
func TestProbeFailureRestartsCooldown(t *testing.T) {
	srv := backend(http.StatusServiceUnavailable)
	defer srv.Close()
	c := newCheck(addr(srv))
	fired := false
	c.OnRecover = func(string) { fired = true }

	kill(t, c)
	expireCooldown(c)
	for _, id := range c.dueForProbe() {
		c.runProbe(id, probeWith(srv))
	}
	if c.Healthy("b1") || fired {
		t.Fatal("a 503 probe recovered the backend")
	}
	if got := c.State("b1"); got != "dead" {
		t.Fatalf("state after failed probe = %q, want dead", got)
	}
	if due := c.dueForProbe(); len(due) != 0 {
		t.Fatalf("probe due immediately after a failed one: %v", due)
	}
}

// The probe holds a backend to the same bar as a real request: an
// answer that is not 502/503/504. A 404 is a live, serving process.
func TestProbeVerdicts(t *testing.T) {
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for _, tc := range []struct {
		status int
		want   bool
	}{
		{200, true}, {204, true}, {404, true}, {500, true},
		{502, false}, {503, false}, {504, false},
	} {
		srv := backend(tc.status)
		if got := httpProbe(client, addr(srv), "/"); got != tc.want {
			t.Errorf("status %d: healthy = %v, want %v", tc.status, got, tc.want)
		}
		srv.Close()
	}

	// Nothing listening: refused.
	srv := backend(200)
	dead := addr(srv)
	srv.Close()
	if httpProbe(client, dead, "/") {
		t.Error("probe to a closed port reported healthy")
	}

	// Accepts but never answers (the docker-pause case): times out.
	hang := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer hang.Close()
	start := time.Now()
	if httpProbe(client, addr(hang), "/") {
		t.Error("probe to a hung backend reported healthy")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("hung probe took %v, should be bounded by the client timeout", took)
	}
}

// End to end through Start's own loop: a dead backend whose cooldown
// has passed comes back by itself, with no request traffic at all.
func TestStartRecoversWithoutTraffic(t *testing.T) {
	srv := backend(http.StatusOK)
	defer srv.Close()
	c := newCheck(addr(srv))
	kill(t, c)
	expireCooldown(c)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.Start(ctx)

	deadline := time.Now().Add(3 * time.Second)
	for !c.Healthy("b1") {
		if time.Now().After(deadline) {
			t.Fatal("backend not recovered by the probe loop within 3s")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Probation -> healthy is NOT a recovery: the backend never stopped
// serving, so its learned state is current and must be kept.
func TestProbationPassIsNotARecovery(t *testing.T) {
	c := newCheck("localhost:1")
	fired := false
	c.OnRecover = func(string) { fired = true }

	for i := 0; i < 3; i++ {
		c.Observe("b1", 0, boom)
	}
	for i := 0; i < 20; i++ { // 100% success in probation
		c.Observe("b1", 0, nil)
	}
	if fired {
		t.Fatal("OnRecover fired on probation -> healthy")
	}
	if !c.Stable("b1") {
		t.Fatal("backend not healthy after passing probation")
	}
}
