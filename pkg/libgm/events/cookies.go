package events

// CookiesUpdated is sent when a response from Google changed the session's cookies.
// The auth data must be persisted, or a restart resumes with the stale cookies.
type CookiesUpdated struct {
	// Names of the cookies that changed (not their values).
	Names []string
}
