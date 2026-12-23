package connector

import (
	"bytes"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
)

// Setting the session active only fails if the request itself fails, e.g. while the network is down for a few
// minutes. The bridge must keep trying for longer than that.
func TestAggressiveSetActiveOutlastsOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		// Without a libgm client every attempt fails.
		gc := &GMClient{UserLogin: &bridgev2.UserLogin{Log: zerolog.New(&logs)}, browserInactiveType: GMBrowserInactive}
		start := time.Now()
		gc.aggressiveSetActive(0)
		if elapsed := time.Since(start); elapsed < 30*time.Minute {
			t.Errorf("gave up after %s", elapsed)
		}
		if n := strings.Count(logs.String(), "Failed to set self as active session"); n != 8 {
			t.Errorf("%d attempts, want 8", n)
		}
	})
}
