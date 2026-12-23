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
		delay, attempt, gen, res := r.takeover(now, reactivateDelay)
		if res == reactivateGaveUp {
			if attempt != reactivateMaxAttempts {
				t.Errorf("gave up after %d attempts, want %d", attempt, reactivateMaxAttempts)
			}
			break
		} else if res != reactivateScheduled {
			t.Fatalf("takeover result %d, want scheduled", res)
		}
		delays = append(delays, delay)
		// The bridge reactivates after the delay and another instance takes the session back at once.
		now = now.Add(delay)
		r.succeeded(gen, now)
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
	if _, _, _, res := r.takeover(now.Add(time.Minute), reactivateDelay); res != reactivateGaveUp {
		t.Errorf("takeover after giving up: result %d, want gave up", res)
	}
	r.reset()
	if r.hasGivenUp() {
		t.Error("still given up after reset")
	}
	if delay, _, _, res := r.takeover(now, reactivateDelay); res != reactivateScheduled || delay != reactivateDelay {
		t.Errorf("after reset: delay %s result %d, want %s scheduled", delay, res, reactivateDelay)
	}
}

func TestReactivatorForgetsAttemptsAfterStablePeriod(t *testing.T) {
	var r reactivator
	now := time.Now()
	for i := 0; i < 3; i++ {
		delay, _, gen, _ := r.takeover(now, reactivateDelay)
		now = now.Add(delay)
		r.succeeded(gen, now)
	}
	// The bridge then stays active for longer than reactivateStableAfter: the next takeover starts over.
	now = now.Add(reactivateStableAfter)
	delay, attempt, _, res := r.takeover(now, reactivateDelay)
	if res != reactivateScheduled || delay != reactivateDelay || attempt != 1 {
		t.Errorf("after a stable period: delay %s attempt %d result %d, want %s 1 scheduled", delay, attempt, res, reactivateDelay)
	}
}

// Failed attempts long after the last successful one must not start the count over: they count up to the
// cap like any other attempt.
func TestReactivatorFailuresAfterStablePeriodAreBounded(t *testing.T) {
	var r reactivator
	now := time.Now()
	delay, _, gen, _ := r.takeover(now, reactivateDelay)
	now = now.Add(delay)
	r.succeeded(gen, now)

	now = now.Add(2 * reactivateStableAfter)
	delay, attempt, gen, res := r.takeover(now, reactivateDelay)
	if res != reactivateScheduled || attempt != 1 {
		t.Fatalf("new takeover: attempt %d result %d, want 1 scheduled", attempt, res)
	}
	for {
		now = now.Add(delay)
		var next int
		delay, next, res = r.failed(gen, reactivateDelay)
		if res == reactivateGaveUp {
			break
		} else if res != reactivateScheduled {
			t.Fatalf("result %d after failure, want scheduled or gave up", res)
		} else if next != attempt+1 {
			t.Fatalf("attempt %d after attempt %d failed, want %d", next, attempt, attempt+1)
		}
		attempt = next
		if attempt > reactivateMaxAttempts {
			t.Fatalf("scheduled attempt %d, more than %d", attempt, reactivateMaxAttempts)
		}
	}
	if attempt != reactivateMaxAttempts {
		t.Errorf("gave up after %d attempts, want %d", attempt, reactivateMaxAttempts)
	}
}

// Repeated "inactive" alerts while an attempt is scheduled don't use up attempts.
func TestReactivatorDedupesAlertsWhilePending(t *testing.T) {
	var r reactivator
	now := time.Now()
	_, _, gen, res := r.takeover(now, reactivateDelay)
	if res != reactivateScheduled {
		t.Fatalf("first takeover result %d, want scheduled", res)
	}
	for i := 0; i < 2*reactivateMaxAttempts; i++ {
		if _, attempt, _, res := r.takeover(now, reactivateDelay); res != reactivatePending || attempt != 1 {
			t.Fatalf("duplicate alert %d: attempt %d result %d, want 1 pending", i+1, attempt, res)
		}
	}
	r.succeeded(gen, now)
	if delay, attempt, _, res := r.takeover(now, reactivateDelay); res != reactivateScheduled || attempt != 2 || delay != 2*reactivateDelay {
		t.Errorf("takeover after the attempt: delay %s attempt %d result %d, want %s 2 scheduled", delay, attempt, res, 2*reactivateDelay)
	}
}

// An attempt that fails after the client was disconnected doesn't schedule another one.
func TestReactivatorStopCancelsAttemptsInFlight(t *testing.T) {
	var r reactivator
	_, _, gen, _ := r.takeover(time.Now(), reactivateDelay)
	fired := make(chan struct{}, 1)
	if !r.arm(gen, time.Hour, func() { fired <- struct{}{} }) {
		t.Fatal("arm failed before stop")
	}
	r.stop()
	if _, _, res := r.failed(gen, reactivateDelay); res != reactivateStopped {
		t.Errorf("failure after stop: result %d, want stopped", res)
	}
	if r.arm(gen, time.Millisecond, func() { fired <- struct{}{} }) {
		t.Error("armed a timer for an attempt from before stop")
	}
	select {
	case <-fired:
		t.Error("a timer fired after stop")
	case <-time.After(20 * time.Millisecond):
	}
	// After stop, a new takeover isn't deduped against the cancelled attempt.
	if _, _, _, res := r.takeover(time.Now(), reactivateDelay); res != reactivateScheduled {
		t.Errorf("takeover after stop: result %d, want scheduled", res)
	}
}

func TestReactivatorAggressiveDelay(t *testing.T) {
	var r reactivator
	if delay, _, _, _ := r.takeover(time.Now(), reactivateAggressiveDelay); delay != reactivateAggressiveDelay {
		t.Errorf("first aggressive delay %s, want %s", delay, reactivateAggressiveDelay)
	}
}
