package connector

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
)

type saveRecorder struct {
	lock    sync.Mutex
	reasons []string
}

func (r *saveRecorder) save(_ context.Context, reason string) {
	r.lock.Lock()
	r.reasons = append(r.reasons, reason)
	r.lock.Unlock()
}

func (r *saveRecorder) get() []string {
	r.lock.Lock()
	defer r.lock.Unlock()
	return append([]string(nil), r.reasons...)
}

func withSessionSaveDelay(t *testing.T, delay time.Duration) {
	old := sessionSaveDelay
	sessionSaveDelay = delay
	t.Cleanup(func() { sessionSaveDelay = old })
}

func TestSessionSaverCoalescesUpdates(t *testing.T) {
	withSessionSaveDelay(t, 20*time.Millisecond)
	var s sessionSaver
	var rec saveRecorder
	for i := 0; i < 5; i++ {
		s.schedule(context.Background(), "cookies updated", rec.save)
	}
	time.Sleep(100 * time.Millisecond)
	if got := rec.get(); len(got) != 1 {
		t.Errorf("saves %q, want one", got)
	}
}

func TestSessionSaverFlushesOnStopAndThenSavesNothing(t *testing.T) {
	withSessionSaveDelay(t, time.Hour)
	var s sessionSaver
	var rec saveRecorder
	s.schedule(context.Background(), "cookies updated", rec.save)
	s.stop(rec.save)
	if got := rec.get(); len(got) != 1 || got[0] != "flush on disconnect" {
		t.Fatalf("saves %q after stop, want the flush", got)
	}
	// Events that arrive after the disconnect (e.g. from a request that was in flight) save nothing.
	sessionSaveDelay = time.Millisecond
	s.schedule(context.Background(), "cookies updated", rec.save)
	s.saveNow(context.Background(), "auth token refreshed", rec.save)
	s.stop(rec.save)
	time.Sleep(20 * time.Millisecond)
	if got := rec.get(); len(got) != 1 {
		t.Fatalf("saves %q after stop, want only the flush", got)
	}
	// Connect starts it again.
	s.start()
	s.saveNow(context.Background(), "auth token refreshed", rec.save)
	if got := rec.get(); len(got) != 2 {
		t.Errorf("saves %q after start, want a second one", got)
	}
}

// A scheduled save whose timer already fired but is waiting for the lock while stop runs must not save
// after stop returned.
func TestSessionSaverTimerRacingStop(t *testing.T) {
	withSessionSaveDelay(t, time.Millisecond)
	for i := 0; i < 50; i++ {
		var s sessionSaver
		var rec saveRecorder
		s.schedule(context.Background(), "cookies updated", rec.save)
		time.Sleep(time.Duration(i%3) * time.Millisecond)
		s.stop(rec.save)
		n := len(rec.get())
		time.Sleep(5 * time.Millisecond)
		if after := len(rec.get()); after != n {
			t.Fatalf("iteration %d: saved %d times after stop returned", i, after-n)
		} else if n != 1 {
			t.Fatalf("iteration %d: %d saves, want exactly one (timer or flush)", i, n)
		}
	}
}

func TestAuthRecoveryExhaustedCode(t *testing.T) {
	cause := events.HTTPError{Action: "polling"}
	cases := []struct {
		err    error
		google bool
		want   status.BridgeStateErrorCode
	}{
		{fmt.Errorf("%w: %w", libgm.ErrAuthRecoveryExhausted, cause), true, GMNotLoggedInCanReauth},
		{fmt.Errorf("%w: %w", libgm.ErrAuthRecoveryExhausted, libgm.ErrNoEmailInConfig), true, GMLoggedOutNoEmailInConfig},
		{fmt.Errorf("%w: %w", libgm.ErrAuthRecoveryExhausted, cause), false, GMNotLoggedIn},
	}
	for i, c := range cases {
		if !errors.Is(c.err, libgm.ErrAuthRecoveryExhausted) {
			t.Fatalf("case %d: test error doesn't wrap ErrAuthRecoveryExhausted", i)
		}
		if got := authRecoveryExhaustedCode(c.err, c.google); got != c.want {
			t.Errorf("case %d: %s, want %s", i, got, c.want)
		}
	}
}

// Logging in again over an invalidated session connects the libgm client without GMClient.Connect, and must
// still resume saving the credentials, which the invalidation stopped.
func TestSessionSaverStartsAfterReloginConnect(t *testing.T) {
	withSessionSaveDelay(t, time.Hour)
	var s sessionSaver
	var rec saveRecorder
	s.stop(rec.save) // invalidateSession -> Disconnect
	if s.running() {
		t.Fatal("saver running after stop")
	}
	if err := s.startAfter(func() error { return errors.New("rejected") }); err == nil {
		t.Fatal("startAfter swallowed the connect error")
	}
	if s.running() {
		t.Error("saver started although connecting failed")
	}
	if err := s.startAfter(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if !s.running() {
		t.Fatal("saver not running after connecting")
	}
	s.saveNow(context.Background(), "cookies updated", rec.save)
	if got := rec.get(); len(got) != 1 {
		t.Errorf("saves %q after logging in again, want one", got)
	}
}
