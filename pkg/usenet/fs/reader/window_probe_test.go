package reader

import (
	"bytes"
	"runtime/pprof"
	"testing"
	"time"
)

// Repeats the start of TestMemoryWindowHoldsTheReadAheadBack and reports what it
// counted when the exact number never shows up.
func TestProbeWindow(t *testing.T) {
	f := newTestFile(t, 40, testSegment)
	pool := newMemoryPool(0)
	reader := f.openInMemory(t, pool)
	stream := newTestStream(t, reader)
	stream.read(0, 1)
	atReturn := f.server.CompletedBodies.Load()
	for deadline := time.Now().Add(5 * time.Second); f.server.CompletedBodies.Load() != 10; time.Sleep(time.Millisecond) {
		if time.Now().Before(deadline) {
			continue
		}
		done := f.server.CompletedBodies.Load()
		t.Errorf("PROBE completed=%d bodies=%d in use=%d completed when the read returned=%d", done, f.server.Bodies.Load(), pool.inUse()/testSegment, atReturn)
		for i := range 12 {
			t.Logf("segment %d: state %d", i, reader.cache.GetState(i))
		}
		if done < 10 {
			var stacks bytes.Buffer
			_ = pprof.Lookup("goroutine").WriteTo(&stacks, 1)
			t.Logf("STALL\n%s", stacks.String())
		}
		return
	}
}
