// mautrix-gmessages - A Matrix-Google Messages puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package phoneagent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// NtfyMessage is one line of ntfy's JSON stream.
type NtfyMessage struct {
	ID      string `json:"id"`
	Time    int64  `json:"time"`
	Event   string `json:"event"`
	Topic   string `json:"topic"`
	Message string `json:"message"`
}

// HTTPError is a non-success response from ntfy.
type HTTPError struct {
	Action     string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("ntfy %s returned HTTP %d: %s", e.Action, e.StatusCode, e.Body)
}

func newHTTPError(action string, resp *http.Response) *HTTPError {
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	return &HTTPError{Action: action, StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(data))}
}

// Ntfy is a minimal ntfy client: publishing to a topic and reading a topic's JSON stream.
type Ntfy struct {
	BaseURL string
	Token   string
	HTTP    *http.Client
}

func (n *Ntfy) topicURL(topic string, suffix string) (string, error) {
	base, err := url.Parse(strings.TrimRight(n.BaseURL, "/"))
	if err != nil {
		return "", fmt.Errorf("invalid ntfy URL: %w", err)
	} else if base.Scheme != "https" && base.Scheme != "http" {
		return "", fmt.Errorf("invalid ntfy URL scheme %q", base.Scheme)
	}
	return base.JoinPath(topic + suffix).String(), nil
}

func (n *Ntfy) authorize(req *http.Request) {
	if n.Token != "" {
		req.Header.Set("Authorization", "Bearer "+n.Token)
	}
}

// Publish posts a message body to a topic.
func (n *Ntfy) Publish(ctx context.Context, topic string, body []byte) error {
	target, err := n.topicURL(topic, "")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return err
	}
	n.authorize(req)
	resp, err := n.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return newHTTPError("publish", resp)
	}
	return nil
}

// Subscribe reads a topic's JSON stream from since (a message ID, a duration like "12h", a unix
// timestamp or "all") until the connection ends or ctx is cancelled, calling handle for every
// message event. It returns the ID of the last message handled.
func (n *Ntfy) Subscribe(ctx context.Context, topic, since string, handle func(*NtfyMessage)) (lastID string, err error) {
	target, err := n.topicURL(topic, "/json")
	if err != nil {
		return "", err
	}
	if since != "" {
		target += "?since=" + url.QueryEscape(since)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return "", err
	}
	n.authorize(req)
	resp, err := n.HTTP.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", newHTTPError("subscribe", resp)
	}
	return readStream(resp.Body, handle)
}

func readStream(r io.Reader, handle func(*NtfyMessage)) (lastID string, err error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var msg NtfyMessage
		if err = json.Unmarshal(line, &msg); err != nil {
			continue
		}
		if msg.Event != "message" {
			continue
		}
		handle(&msg)
		lastID = msg.ID
	}
	err = scanner.Err()
	if err == nil {
		err = io.EOF
	}
	return lastID, err
}
