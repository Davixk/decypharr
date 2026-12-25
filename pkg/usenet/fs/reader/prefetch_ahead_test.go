package reader

import "testing"

func TestPrefetchAheadSegments(t *testing.T) {
	const mb = 1 << 20
	for _, tc := range []struct {
		name                string
		readAhead, segBytes int64
		want                int
	}{
		{"large segments keep the floor", 64 * mb, 4 * mb, 32},
		{"window decides between the bounds", 64 * mb, 1 * mb, 64},
		{"small segments hit the ceiling", 64 * mb, 100 << 10, 256},
		{"read-ahead off", 0, 4 * mb, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := PrefetchAheadSegments(tc.readAhead, []SegmentMeta{{Bytes: tc.segBytes}}); got != tc.want {
				t.Fatalf("PrefetchAheadSegments = %d, want %d", got, tc.want)
			}
		})
	}
}
