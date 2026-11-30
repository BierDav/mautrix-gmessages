package libgm

import (
	"context"
	"net/http"
	"slices"
	"testing"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

func responseSettingCookies(cookies ...string) *http.Response {
	return &http.Response{Header: http.Header{"Set-Cookie": cookies}}
}

func TestUpdateCookiesFromResponse(t *testing.T) {
	ad := &AuthData{Cookies: map[string]string{"SID": "sid", "__Secure-1PSIDTS": "old", "SAPISID": "sapisid"}}
	changed := ad.UpdateCookiesFromResponse(responseSettingCookies(
		"__Secure-1PSIDTS=new; Domain=.google.com; Path=/; Secure",
		"SID=sid; Domain=.google.com",                                          // unchanged
		"NID=fresh; Domain=.google.com",                                        // new
		"SAPISID=; Domain=.google.com; Max-Age=0",                              // deleted: ignored
		"HSID=gone; Domain=.google.com; Expires=Thu, 01 Jan 1970 00:00:00 GMT", // expired: ignored
	))
	slices.Sort(changed)
	if want := []string{"NID", "__Secure-1PSIDTS"}; !slices.Equal(changed, want) {
		t.Errorf("changed %q, want %q", changed, want)
	}
	want := map[string]string{"SID": "sid", "__Secure-1PSIDTS": "new", "SAPISID": "sapisid", "NID": "fresh"}
	if len(ad.Cookies) != len(want) {
		t.Errorf("cookies %v, want %v", ad.Cookies, want)
	}
	for name, value := range want {
		if ad.Cookies[name] != value {
			t.Errorf("cookie %s = %q, want %q", name, ad.Cookies[name], value)
		}
	}
	if changed := ad.UpdateCookiesFromResponse(responseSettingCookies("SID=sid")); len(changed) != 0 {
		t.Errorf("an unchanged cookie reported changes %q", changed)
	}
}

func TestUpdateCookiesFromResponseWithoutCookieSession(t *testing.T) {
	ad := &AuthData{}
	if changed := ad.UpdateCookiesFromResponse(responseSettingCookies("NID=x")); changed != nil || ad.Cookies != nil {
		t.Errorf("a session without cookies took cookies from a response: %q, %v", changed, ad.Cookies)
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
	var updates []*events.CookiesUpdated
	for _, evt := range rec.snapshot() {
		if u, ok := evt.(*events.CookiesUpdated); ok {
			updates = append(updates, u)
		}
	}
	if len(updates) != 1 || !slices.Equal(updates[0].Names, []string{"__Secure-1PSIDCC"}) {
		t.Errorf("got CookiesUpdated events %+v, want one for __Secure-1PSIDCC", updates)
	}
}

// Fourth review, finding 2: the cookie version only changes with the cookies that identify or authenticate
// the session, not with SIDCC and friends, which Google updates on nearly every response.
func TestCookiesVersionIgnoresSIDCCChurn(t *testing.T) {
	ad := &AuthData{}
	ad.SetCookies(map[string]string{"SID": "sid", "__Secure-1PSIDTS": "old", "SIDCC": "old"})
	version := ad.CookiesVersion()
	changed := ad.UpdateCookiesFromResponse(responseSettingCookies(
		"SIDCC=new; Domain=.google.com", "__Secure-1PSIDCC=new; Domain=.google.com",
		"__Secure-3PSIDCC=new; Domain=.google.com", "NID=new; Domain=.google.com",
	))
	if len(changed) != 4 {
		t.Errorf("changed %q, want all four cookies reported", changed)
	}
	if got := ad.CookiesVersion(); got != version {
		t.Errorf("cookie version changed from %d to %d on SIDCC churn", version, got)
	}
	for _, name := range []string{"__Secure-1PSIDTS", "__Secure-3PSIDTS", "SID", "SAPISID", "__Secure-OSID"} {
		ad.UpdateCookiesFromResponse(responseSettingCookies(name + "=rotated; Domain=.google.com"))
		if got := ad.CookiesVersion(); got == version {
			t.Errorf("cookie version didn't change when %s changed", name)
		} else {
			version = got
		}
	}
}
