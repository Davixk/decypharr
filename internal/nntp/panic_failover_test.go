package nntp

import (
	"context"
	"testing"

	"github.com/sirrobot01/decypharr/internal/customerror"
)

// A runtime panic carries a runtime.Error, not a string. Rendering the recovered
// error used to panic a second time, outside any recover, and take down the
// process with every stream in it.
func TestRuntimePanicInOperationIsAnErrorNotACrash(t *testing.T) {
	client, pool, cleanup := newPoolTestClient(t, 0)
	defer cleanup()

	err := client.ExecuteWithFailover(context.Background(), func(*Connection) error {
		var segments []int
		_ = segments[len(pool.conns)+1]
		return nil
	})
	if !customerror.IsPanicError(err) {
		t.Fatalf("ExecuteWithFailover error = %v, want the recovered panic", err)
	}
	if err.Error() == "" || IsContentMissingError(err) {
		t.Fatalf("panic rendered as %q; it must be readable and never a content verdict", err)
	}
	if got := len(pool.slots); got != 0 {
		t.Fatalf("checked-out slots after a panic = %d, want 0", got)
	}
}
