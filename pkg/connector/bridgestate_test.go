package connector

import (
	"errors"
	"fmt"
	"testing"

	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
)

func TestListenErrorCode(t *testing.T) {
	cases := []struct {
		err  error
		want status.BridgeStateErrorCode
	}{
		{fmt.Errorf("%w: %w", libgm.ErrAuthRecovering, events.HTTPError{Action: "polling"}), GMAuthRetrying},
		{fmt.Errorf("%w: 3 responses in a row without a valid stream", libgm.ErrLongPollStreamInvalid), GMStreamInvalid},
		{errors.New("long polling response wasn't a valid stream"), GMListenError},
	}
	for i, c := range cases {
		if got := listenErrorCode(c.err); got != c.want {
			t.Errorf("case %d (%v): got %s, want %s", i, c.err, got, c.want)
		}
	}
	if status.BridgeStateHumanErrors[GMStreamInvalid] == "" {
		t.Error("no message for gm-stream-invalid")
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
