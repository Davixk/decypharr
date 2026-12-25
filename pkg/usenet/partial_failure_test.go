package usenet

import (
	"os"
	"testing"

	"google.golang.org/protobuf/proto"
)

// Older versions wrote IsBad and the failed status on the first dead file. Both
// on-disk formats must read back as a finished NZB with one dead file, while an
// NZB with nothing left, or one that never parsed, stays failed.
func TestDecodeWithdrawsOnlyAPartialFailure(t *testing.T) {
	formats := map[string]bool{"v2": true, "protobuf": false}
	cases := []struct {
		name string
		dead int
		bad  bool
	}{{"one of three dead", 1, false}, {"all dead", 3, true}, {"failed without a dead file", 0, true}}

	for format, v2 := range formats {
		for _, tc := range cases {
			t.Run(format+"/"+tc.name, func(t *testing.T) {
				store := newTestNZBStorage(t)
				const id = "partial-failure"
				nzb := multiFileNZB(id, "a.mkv", "b.mkv", "c.mkv")
				nzb.IsBad, nzb.Status, nzb.FailMessage = true, NZBStatusFailed, "430"
				for i := range tc.dead {
					nzb.Files[i].IsDeleted = true
				}
				mustAddNZB(t, store, nzb)
				if !v2 {
					data, err := proto.Marshal(nzbToProto(nzb))
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(store.metaFilePath(id), data, 0o600); err != nil {
						t.Fatal(err)
					}
				}

				full, err := store.GetNZB(id)
				if err != nil {
					t.Fatal(err)
				}
				header, err := store.GetNZBHeader(id)
				if err != nil {
					t.Fatal(err)
				}
				if full.IsBad != tc.bad || header.IsBad != tc.bad {
					t.Errorf("bad = %t (header %t), want %t", full.IsBad, header.IsBad, tc.bad)
				}
				if failed := full.Status == NZBStatusFailed; failed != tc.bad {
					t.Errorf("status = %q, want failed = %t", full.Status, tc.bad)
				}
				dead, total := countDeadFiles(full)
				if dead != tc.dead || total != 3 || full.FailMessage != "430" {
					t.Errorf("%d/%d dead, message %q; the evidence was not kept", dead, total, full.FailMessage)
				}
			})
		}
	}
}

// A file can also be permanently unusable without a dead article. Such a verdict
// is not durable, so the caller names the files its own request found.
func TestNothingServableCountsMarksAndTheCallersFailures(t *testing.T) {
	store := newTestNZBStorage(t)
	const id = "nothing-servable"
	nzb := multiFileNZB(id, "a.mkv", "b.mkv")
	nzb.Files[0].IsDeleted = true
	mustAddNZB(t, store, nzb)
	u := newTestUsenet(store)

	for _, tc := range []struct {
		failing []string
		want    bool
	}{{nil, false}, {[]string{"a.mkv"}, false}, {[]string{"unknown.mkv"}, false}, {[]string{"b.mkv"}, true}} {
		got, err := u.NothingServable(id, nzb.Generation, tc.failing)
		if err != nil || got != tc.want {
			t.Errorf("failing %v: nothing servable = %t, %v; want %t", tc.failing, got, err, tc.want)
		}
	}
	if after, _ := store.GetNZB(id); after.Files[1].IsDeleted {
		t.Error("asking marked a file")
	}
	if _, err := u.NothingServable("no-such-nzb", "", []string{"a.mkv"}); err == nil {
		t.Error("missing metadata must not count as nothing left")
	}
}
