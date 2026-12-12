package healthcheck

import (
	"errors"
	"testing"

	"snix/proxy/registry"
)

// OnRecover fires exactly once, on dead -> healthy, and runs without
// c.mu held — the hook here calls back into the Check, which would
// deadlock if Observe still held the lock.
func TestOnRecoverFiresOnceOutsideTheLock(t *testing.T) {
	reg := registry.New()
	reg.Add("b1", "localhost:1")
	c := New(reg)

	var calls []string
	c.OnRecover = func(id string) {
		_ = c.Stable(id) // takes c.mu: deadlocks if called under it
		calls = append(calls, id)
	}

	boom := errors.New("boom")
	for i := 0; i < 3; i++ { // healthy -> probation
		c.Observe("b1", 0, boom)
	}
	for i := 0; i < 20; i++ { // probation -> dead
		c.Observe("b1", 0, boom)
	}
	if len(calls) != 0 {
		t.Fatalf("OnRecover fired while dying: %v", calls)
	}

	c.Observe("b1", 0, boom) // failed half-open probe: stays dead
	c.Observe("b1", 0, nil)  // successful probe: dead -> healthy
	c.Observe("b1", 0, nil)  // already healthy: must not fire again

	if len(calls) != 1 || calls[0] != "b1" {
		t.Fatalf("OnRecover calls = %v, want exactly [b1]", calls)
	}
	if !c.Stable("b1") {
		t.Fatal("backend not healthy after successful probe")
	}
}

// Probation -> healthy is NOT a recovery: the backend never stopped
// serving, so its learned state is current and must be kept.
func TestProbationPassIsNotARecovery(t *testing.T) {
	reg := registry.New()
	reg.Add("b1", "localhost:1")
	c := New(reg)
	fired := false
	c.OnRecover = func(string) { fired = true }

	boom := errors.New("boom")
	for i := 0; i < 3; i++ {
		c.Observe("b1", 0, boom)
	}
	for i := 0; i < 20; i++ { // 100% success in probation
		c.Observe("b1", 0, nil)
	}
	if fired {
		t.Fatal("OnRecover fired on probation -> healthy")
	}
}
