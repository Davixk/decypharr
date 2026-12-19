package server

import (
	"encoding/json"
	"testing"
)

// 🛑 Only an explicit `"dry_run": false` may write. Omitting the field, or
// sending null, must read only: a client that forgets the flag gets a report,
// never a change.
func TestClearBadDefaultsToDryRun(t *testing.T) {
	cases := map[string]bool{
		`{"infohashes":["a"]}`:                 true,
		`{"infohashes":["a"],"dry_run":null}`:  true,
		`{"infohashes":["a"],"dry_run":true}`:  true,
		`{"infohashes":["a"],"dry_run":false}`: false,
	}
	for body, want := range cases {
		var req clearBadRequest
		if err := json.Unmarshal([]byte(body), &req); err != nil {
			t.Fatalf("%s: %v", body, err)
		}
		if got := req.dryRun(); got != want {
			t.Errorf("%s: dryRun = %t, want %t", body, got, want)
		}
	}
}
