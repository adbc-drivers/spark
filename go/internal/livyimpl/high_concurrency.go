// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package livyimpl

// Microsoft Fabric high-concurrency sessions: each connection gets its own
// REPL in a Spark session shared by every acquire with the same sessionTag.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/adbc-drivers/spark/go/sparkutil"
	"github.com/apache/arrow-adbc/go/adbc"
)

// AcquireHighConcurrencySessionRequest is a session request plus the sessionTag.
type AcquireHighConcurrencySessionRequest struct {
	CreateSessionRequest
	SessionTag string `json:"sessionTag,omitempty"`
}

// HighConcurrencySession is one high-concurrency session (a REPL).
type HighConcurrencySession struct {
	ID                     SessionID `json:"id"`
	SessionID              string    `json:"sessionId"`
	ReplID                 string    `json:"replId"`
	State                  string    `json:"state"`
	SessionTag             string    `json:"sessionTag"`
	FabricSessionStateInfo *struct {
		ErrorMessage string `json:"errorMessage"`
	} `json:"fabricSessionStateInfo,omitempty"`
}

const (
	hcStateNotStarted = "NotStarted"
	hcStateStarting   = "starting"
	hcStateAcquiring  = "AcquiringHighConcurrencySession"
	hcStateIdle       = "Idle"
	hcStateDead       = "Dead"
	hcStateKilled     = "Killed"
	hcStateFailed     = "Failed"
	hcStateError      = "Error"
)

func highConcurrencySessionPath(id SessionID) string {
	return fmt.Sprintf("/highConcurrencySessions/%s", url.PathEscape(string(id)))
}

// AcquireHighConcurrencySession requests a REPL and returns its ID.
func (c *livyClient) AcquireHighConcurrencySession(ctx context.Context, req AcquireHighConcurrencySessionRequest) (SessionID, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return "", adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("[spark] failed to serialize AcquireHighConcurrencySessionRequest: %v", err),
		}
	}

	resp, err := c.doRequest(ctx, "POST", "/highConcurrencySessions", bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close() //nolint:errcheck

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusAccepted {
		body, _ := io.ReadAll(resp.Body)
		return "", adbc.Error{
			Code: sparkutil.HttpStatusToCode(resp.StatusCode),
			Msg:  fmt.Sprintf("[spark] failed to acquire high-concurrency session: (%d) %s", resp.StatusCode, string(body)),
		}
	}

	var session HighConcurrencySession
	if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
		return "", adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("[spark] failed to decode AcquireHighConcurrencySession response: %v", err),
		}
	}
	if session.ID == "" {
		return "", adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  "[spark] AcquireHighConcurrencySession response has no id",
		}
	}
	return session.ID, nil
}

// GetHighConcurrencySession retrieves a high-concurrency session.
func (c *livyClient) GetHighConcurrencySession(ctx context.Context, id SessionID) (*HighConcurrencySession, error) {
	resp, err := c.doRequest(ctx, "GET", highConcurrencySessionPath(id), nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close() //nolint:errcheck

	// Same error as GetSession, so callers handle both modes alike.
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("failed to get session: status=%d, body=%s", resp.StatusCode, string(body))
	}

	var session HighConcurrencySession
	if err := json.NewDecoder(resp.Body).Decode(&session); err != nil {
		return nil, fmt.Errorf("failed to decode GetHighConcurrencySession response: %w", err)
	}
	return &session, nil
}

// WaitForHighConcurrencySessionReady waits until the REPL is idle; errors
// match WaitForSessionReady.
func (c *livyClient) WaitForHighConcurrencySessionReady(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if timeout > 0 && time.Now().After(deadline) {
				return fmt.Errorf("timeout waiting for session to be ready")
			}

			session, err := c.GetHighConcurrencySession(ctx, c.sessionID)
			if err != nil {
				return fmt.Errorf("failed to get session status: %w", err)
			}

			switch {
			case strings.EqualFold(session.State, hcStateIdle):
				if session.SessionID == "" || session.ReplID == "" {
					// Idle is reported briefly before the REPL is assigned.
					continue
				}
				c.livySessionID = session.SessionID
				c.replID = session.ReplID
				return nil
			case oneOfFold(session.State, hcStateDead, hcStateKilled, hcStateFailed, hcStateError):
				msg := fmt.Sprintf("session failed with state: %s", session.State)
				if info := session.FabricSessionStateInfo; info != nil && info.ErrorMessage != "" {
					msg += ": " + info.ErrorMessage
				}
				return fmt.Errorf("%s", msg)
			case oneOfFold(session.State, hcStateNotStarted, hcStateStarting, hcStateAcquiring):
				continue
			default:
				return fmt.Errorf("unexpected session state: %s", session.State)
			}
		}
	}
}

func oneOfFold(s string, values ...string) bool {
	for _, v := range values {
		if strings.EqualFold(s, v) {
			return true
		}
	}
	return false
}
