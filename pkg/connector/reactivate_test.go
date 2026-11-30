package connector

import (
	"testing"
	"time"
)

func TestReactivatorBacksOffAndGivesUpOnPingPong(t *testing.T) {
	var r reactivator
	now := time.Now()
	var delays []time.Duration
	for {
		delay, takeover, ok := r.next(now, reactivateDelay)
		if !ok {
			if takeover != reactivateMaxTakeovers {
				t.Errorf("gave up after %d takeovers, want %d", takeover, reactivateMaxTakeovers)
			}
			break
		}
		delays = append(delays, delay)
		// The bridge reactivates after the delay and another instance takes the session back at once.
		now = now.Add(delay)
		r.reactivated(now)
		if len(delays) > 100 {
			t.Fatal("never gave up")
		}
	}
	want := []time.Duration{
		30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute,
		8 * time.Minute, 16 * time.Minute, 32 * time.Minute, time.Hour,
	}
	if len(delays) != len(want) {
		t.Fatalf("delays %v, want %v", delays, want)
	}
	for i := range want {
		if delays[i] != want[i] {
			t.Errorf("delay %d is %s, want %s", i+1, delays[i], want[i])
		}
	}
	if !r.hasGivenUp() {
		t.Error("hasGivenUp is false after giving up")
	}
	// Still given up later, until set-active resets it.
	if _, _, ok := r.next(now.Add(time.Minute), reactivateDelay); ok {
		t.Error("reactivated again after giving up")
	}
	r.reset()
	if r.hasGivenUp() {
		t.Error("still given up after reset")
	}
	if delay, _, ok := r.next(now, reactivateDelay); !ok || delay != reactivateDelay {
		t.Errorf("after reset: delay %s ok %v, want %s true", delay, ok, reactivateDelay)
	}
}

func TestReactivatorForgetsTakeoversAfterStablePeriod(t *testing.T) {
	var r reactivator
	now := time.Now()
	for i := 0; i < 3; i++ {
		delay, _, _ := r.next(now, reactivateDelay)
		now = now.Add(delay)
		r.reactivated(now)
	}
	// The bridge then stays active for longer than reactivateStableAfter: the next takeover starts over.
	now = now.Add(reactivateStableAfter)
	delay, takeover, ok := r.next(now, reactivateDelay)
	if !ok || delay != reactivateDelay || takeover != 1 {
		t.Errorf("after a stable period: delay %s takeover %d ok %v, want %s 1 true", delay, takeover, ok, reactivateDelay)
	}
}

func TestReactivatorAggressiveDelay(t *testing.T) {
	var r reactivator
	if delay, _, _ := r.next(time.Now(), reactivateAggressiveDelay); delay != reactivateAggressiveDelay {
		t.Errorf("first aggressive delay %s, want %s", delay, reactivateAggressiveDelay)
	}
}
