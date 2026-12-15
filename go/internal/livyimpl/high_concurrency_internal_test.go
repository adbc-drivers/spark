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

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCheckHighConcurrencyReadiness(t *testing.T) {
	failed := &HighConcurrencySession{State: "Failed"}
	failed.FabricSessionStateInfo = &struct {
		ErrorMessage string `json:"errorMessage"`
	}{ErrorMessage: "out of capacity"}

	cases := []struct {
		name    string
		session *HighConcurrencySession
		ready   bool
		errMsg  string
	}{
		{"not started", &HighConcurrencySession{State: "NotStarted"}, false, ""},
		{"starting", &HighConcurrencySession{State: "starting"}, false, ""},
		{"acquiring", &HighConcurrencySession{State: "AcquiringHighConcurrencySession"}, false, ""},
		{"idle with missing ids", &HighConcurrencySession{State: "Idle"}, false, ""},
		{"idle missing repl id", &HighConcurrencySession{State: "Idle", SessionID: "s"}, false, ""},
		{"idle missing session id", &HighConcurrencySession{State: "Idle", ReplID: "r"}, false, ""},
		{"idle ready", &HighConcurrencySession{State: "Idle", SessionID: "s", ReplID: "r"}, true, ""},
		{"state is case-insensitive", &HighConcurrencySession{State: "idle", SessionID: "s", ReplID: "r"}, true, ""},
		{"dead", &HighConcurrencySession{State: "Dead"}, false, "session failed with state: Dead"},
		{"killed", &HighConcurrencySession{State: "Killed"}, false, "session failed with state: Killed"},
		{"error", &HighConcurrencySession{State: "Error"}, false, "session failed with state: Error"},
		{"failed with message", failed, false, "session failed with state: Failed: out of capacity"},
		{"unknown", &HighConcurrencySession{State: "Bogus"}, false, "unexpected session state: Bogus"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ready, err := checkHighConcurrencyReadiness(tc.session)
			assert.Equal(t, tc.ready, ready)
			if tc.errMsg == "" {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, tc.errMsg)
			}
		})
	}
}
