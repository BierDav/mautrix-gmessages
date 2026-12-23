package libgm

import (
	"context"
	"maps"
	"net/http"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

func responseSettingCookies(cookies ...string) *http.Response {
	return &http.Response{Header: http.Header{"Set-Cookie": cookies}}
}

// A response that takes away a cookie the session needs changes neither the cookies the client sends nor the
// saved ones: whether the session is gone is up to the auth recovery, which needs them to find out.
func TestClientKeepsRequiredCookies(t *testing.T) {
	fake := newFakeGoogle(t)
	cli, rec := newTestGoogleClient(t, fake)
	before := maps.Clone(cli.AuthData.Cookies)
	if before["SAPISID"] == "" {
		t.Fatal("the test client has no SAPISID cookie")
	}
	gen := cli.sessionGen.Load()
	cli.updateCookies(gen, responseSettingCookies(
		"SAPISID=; Domain=.google.com; Max-Age=0",
		"NID=signed-out; Domain=.google.com",
	))
	if !maps.Equal(cli.AuthData.Cookies, before) {
		t.Errorf("cookies %v, want %v", cli.AuthData.Cookies, before)
	}
	if n := rec.countOf(isEvent[*events.CookiesUpdated]); n != 0 {
		t.Errorf("got %d CookiesUpdated events for a rejected response", n)
	}
	cli.updateCookies(gen, responseSettingCookies("NID=fresh; Domain=.google.com"))
	if cli.AuthData.Cookies["NID"] != "fresh" || cli.AuthData.Cookies["SAPISID"] != before["SAPISID"] {
		t.Errorf("cookies after an accepted change: %v", cli.AuthData.Cookies)
	}
	if n := rec.countOf(isEvent[*events.CookiesUpdated]); n != 1 {
		t.Errorf("got %d CookiesUpdated events, want 1", n)
	}
}

func TestClientReportsCookieChanges(t *testing.T) {
	fake := newFakeGoogle(t)
	fake.handle(util.SendMessageURLGoogle, func(req *http.Request, n int) *http.Response {
		resp := respond(req, http.StatusOK, ContentTypePBLite, []byte("[]"))
		if n == 1 {
			resp.Header.Add("Set-Cookie", "__Secure-1PSIDCC=rotated; Domain=.google.com")
		}
		return resp
	})
	cli, rec := newTestGoogleClient(t, fake)
	for i := 0; i < 2; i++ {
		if err := cli.UpdateSettings(context.Background(), &gmproto.SettingsUpdateRequest{}); err != nil {
			t.Fatalf("request %d failed: %v", i+1, err)
		}
	}
	if n := rec.countOf(isEvent[*events.CookiesUpdated]); n != 1 {
		t.Errorf("got %d CookiesUpdated events, want 1", n)
	}
}
