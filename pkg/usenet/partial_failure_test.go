package usenet

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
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

// The evidence of a mark is a trailer that builds from before it never reach:
// what they read is byte for byte the header they wrote themselves. If such a
// build rewrites the NZB the evidence is gone, and the mark counts as unverified.
func TestFailedArticlesAreInvisibleToOlderBuilds(t *testing.T) {
	store := newTestNZBStorage(t)
	const id = "evidence"
	mustAddNZB(t, store, multiFileNZB(id, "a.mkv", "b.mkv", "c.mkv"))
	u := newTestUsenet(store)
	before, err := store.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	dead := before.Files[1].Segments[0].MessageID
	_ = u.recordPermanentArticleFailure(id, "b.mkv", nntp.WithArticle(errors.New("430 no such article"), dead))

	want := []storage.NZBFailedArticle{{MessageID: dead, Segment: 0}}
	for name, load := range map[string]func(string) (*storage.NZB, error){"full": store.GetNZB, "header": store.GetNZBHeader} {
		nzb, err := load(id)
		if err != nil {
			t.Fatal(err)
		}
		if len(nzb.Files[0].FailedArticles)+len(nzb.Files[2].FailedArticles) != 0 || !slices.Equal(nzb.Files[1].FailedArticles, want) {
			t.Fatalf("%s decode: evidence = %+v, want only b.mkv to have %+v", name, nzb.Files, want)
		}
	}

	marked, err := store.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	full := encodeHeader(marked)
	marked.Files[1].FailedArticles = nil
	older := encodeHeader(marked)
	if len(full) == len(older) || !bytes.HasPrefix(full, older) {
		t.Fatal("the evidence is not a pure trailer, so an older build misreads the metadata")
	}
	if decoded, _, err := decodeHeader(older); err != nil || !decoded.Files[1].IsDeleted || decoded.Files[1].FailedArticles != nil {
		t.Fatalf("mark written by an older build = %+v, %v; want it valid without evidence", decoded, err)
	}
	for cut := len(older) + 1; cut < len(full); cut++ {
		if _, _, err := decodeHeader(full[:cut]); err == nil {
			t.Fatalf("a header cut to %d of %d bytes decoded without an error", cut, len(full))
		}
	}

	if _, err := u.ClearFailure(id, "", false); err != nil {
		t.Fatal(err)
	}
	if cleared, err := store.GetNZB(id); err != nil || cleared.Files[1].FailedArticles != nil {
		t.Fatalf("evidence after clearing the mark = %+v, %v; want none", cleared.Files[1].FailedArticles, err)
	}
}

func TestFailedArticlesAreCappedAndUnique(t *testing.T) {
	file := &storage.NZBFile{}
	for i := range 2 * maxFailedArticles {
		file.Segments = append(file.Segments, storage.NZBSegment{MessageID: fmt.Sprintf("article-%d", i)})
	}
	recordFailedArticle(file, "")
	recordFailedArticle(file, "not-in-this-file")
	if len(file.FailedArticles) != 0 {
		t.Fatalf("recorded %+v, want nothing that names no article of the file", file.FailedArticles)
	}
	for i := range file.Segments {
		recordFailedArticle(file, file.Segments[i].MessageID)
		recordFailedArticle(file, file.Segments[i].MessageID)
	}
	if len(file.FailedArticles) != maxFailedArticles {
		t.Fatalf("recorded %d articles, want %d", len(file.FailedArticles), maxFailedArticles)
	}
	for i, article := range file.FailedArticles {
		if article.Segment != i || article.MessageID != file.Segments[i].MessageID {
			t.Fatalf("article %d = %+v, want the first ones in order, once each", i, article)
		}
	}
}
