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
