package libgm

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// A long polling response that's never a valid stream (Google keeps sending a sign-in page) is never fatal,
// backs off up to a cap, and is reported with a distinct error after a few in a row.
func TestLongPollReportsRepeatedInvalidStreams(t *testing.T) {
	withInvalidStreamBackoff(t, time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusOK, "text/html; charset=utf-8", []byte("<!DOCTYPE html><title>Sign in</title>"))
	})
	cli, rec := newTestGoogleClient(t, fake)
	cli.Logger = zerolog.Nop()
	done := make(chan bool, 1)
	go func() { done <- cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil) }()
	isStreamInvalid := func(evt any) bool {
		temp, ok := evt.(*events.ListenTemporaryError)
		return ok && errors.Is(temp.Error, ErrLongPollStreamInvalid)
	}
	rec.waitFor(t, "ErrLongPollStreamInvalid", isStreamInvalid)
	cli.closeLongPolling()
	<-done

	var temps []*events.ListenTemporaryError
	for _, evt := range rec.snapshot() {
		if temp, ok := evt.(*events.ListenTemporaryError); ok {
			temps = append(temps, temp)
		}
	}
	if len(temps) < invalidStreamsReported {
		t.Fatalf("got %d temporary errors", len(temps))
	}
	for i, temp := range temps[:invalidStreamsReported] {
		if got, want := errors.Is(temp.Error, ErrLongPollStreamInvalid), i == invalidStreamsReported-1; got != want {
			t.Errorf("invalid stream %d: distinct error %v, want %v (%v)", i+1, got, want, temp.Error)
		}
	}
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
		t.Errorf("got %d ListenFatalError events for invalid streams", n)
	}
}

func TestInvalidStreamDelayIsCapped(t *testing.T) {
	if got := invalidStreamDelay(1); got != 2*invalidStreamBackoff {
		t.Errorf("first delay %s, want %s", got, 2*invalidStreamBackoff)
	}
	if got := invalidStreamDelay(1000); got != invalidStreamMaxBackoff {
		t.Errorf("delay after many errors %s, want the cap %s", got, invalidStreamMaxBackoff)
	}
	if invalidStreamMaxBackoff != 5*time.Minute {
		t.Errorf("cap is %s, want 5m", invalidStreamMaxBackoff)
	}
}
