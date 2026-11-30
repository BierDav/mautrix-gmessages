package libgm

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// rotateCookiesBody is the request body Google's own pages send to RotateCookies.
const rotateCookiesBody = `[000,"-0000000000000000000"]`

// RotateCookies asks Google to rotate the session's short-lived cookies (__Secure-1PSIDTS and friends),
// the way Google's web pages do periodically. New cookies arrive as Set-Cookie headers and are merged into
// the auth data. It is a no-op for sessions without Google account cookies.
func (c *Client) RotateCookies(ctx context.Context) error {
	if c == nil {
		return ErrClientIsNil
	} else if !c.AuthData.IsGoogleAccount() || !c.AuthData.HasCookies() {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, util.RotateCookiesURL, strings.NewReader(rotateCookiesBody))
	if err != nil {
		return fmt.Errorf("failed to prepare request: %w", err)
	}
	req.Header.Set("content-type", "application/json")
	req.Header.Set("user-agent", util.UserAgent)
	req.Header.Set("origin", "https://accounts.google.com")
	gen, err := c.requestGen(ctx)
	if err != nil {
		return err
	}
	req = c.AuthData.addCookiesToRequest(req)
	// The SAPISIDHASH that AddCookiesToRequest adds is for the Messages origin.
	req.Header.Del("Authorization")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	body := tryReadBody(resp.Body)
	c.updateCookiesFromResponse(gen, resp)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return events.HTTPError{Action: "rotating cookies", Resp: resp, Body: body}
	}
	return nil
}

// updateCookiesFromResponse merges the response's Set-Cookie headers into the auth data and, if a cookie
// changed, sends a CookiesUpdated event so that the new cookies are persisted. gen is the session generation
// the request was sent in: if the client was disconnected since, the cookies are ignored.
func (c *Client) updateCookiesFromResponse(gen uint64, resp *http.Response) {
	var changed []string
	c.mutateAuthData(gen, func(ad *AuthData) { changed = ad.updateCookiesFromResponseLocked(resp) })
	if len(changed) > 0 {
		c.Logger.Debug().Strs("cookie_names", changed).Msg("Google updated session cookies")
		c.triggerEvent(&events.CookiesUpdated{Names: changed})
	}
}
