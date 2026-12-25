package rar

import (
	"errors"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
)

// Some writers leave the unpacked size out. Then no sum can show that data is
// missing, only the split flags.
func TestMergeWithoutSizes(t *testing.T) {
	at := func(num int, before, after bool) *volume {
		return &volume{num: num, parts: []part{{
			path: "movie.mkv", off: int64(num) * 100, n: 100, size: -1, stored: true, before: before, after: after,
		}}}
	}
	for name, tc := range map[string]struct {
		vs   []*volume
		want int64
	}{
		"complete":     {[]*volume{at(0, false, true), at(1, true, true), at(2, true, false)}, 300},
		"last missing": {[]*volume{at(0, false, true), at(1, true, true)}, 0},
		"out of order": {[]*volume{at(1, true, true), at(0, false, true), at(2, true, false)}, 0},
	} {
		entries, err := merge(tc.vs)
		if tc.want == 0 {
			if !errors.Is(err, archive.ErrVolumes) {
				t.Errorf("%s: merged to %+v, error %v, want ErrVolumes", name, entries, err)
			}
			continue
		}
		if err != nil || len(entries) != 1 || entries[0].Size != tc.want {
			t.Errorf("%s: merged to %+v, error %v", name, entries, err)
		}
	}
}
