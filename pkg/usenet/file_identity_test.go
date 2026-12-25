package usenet

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"google.golang.org/protobuf/proto"
)

const sharedName = "VIDEO_TS.IFO"

// twoDiscNZB holds two files with one name. They differ in size, so a test can
// tell which one it was given.
func twoDiscNZB(id string, paths [2]string) *storage.NZB {
	nzb := &storage.NZB{ID: id, TotalSize: 30, Status: NZBStatusCompleted}
	for i, size := range []int64{10, 20} {
		file := lifecycleTestNZB(id, sharedName, size).Files[0]
		file.InternalPath = paths[i]
		file.Segments[0].MessageID = []string{"disc1@seg", "disc2@seg"}[i]
		nzb.Files = append(nzb.Files, file)
	}
	return nzb
}

var namesakeShapes = map[string][2]string{
	"paths differ": {"disc1/" + sharedName, "disc2/" + sharedName},
	"no paths":     {"", ""},
}

// hookedReader runs before ahead of every read.
type hookedReader struct {
	*stubReaderAt
	before func()
}

func (h hookedReader) ReadAtContext(ctx context.Context, p []byte, off int64) (int, error) {
	h.before()
	return h.stubReaderAt.ReadAtContext(ctx, p, off)
}

// Two reads of the same dead file fail together. The first one marks it, which
// moves the bare name on to the live namesake, so the second must still land on
// the file it was reading.
func TestAReadFailureMarksOnlyTheFileThatWasRead(t *testing.T) {
	type failure struct {
		paths    [2]string
		failFrom int64 // the first chunk, or past it once the response has started
	}
	cases := map[string]failure{}
	for shape, paths := range namesakeShapes {
		cases[shape+"/first chunk"] = failure{paths, 0}
		cases[shape+"/mid-stream"] = failure{paths, streamFirstChunkSize}
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			const id = "two-discs"
			store := newTestNZBStorage(t)
			nzb := twoDiscNZB(id, tc.paths)
			mustAddNZB(t, store, nzb)
			u := newTestUsenet(store)
			u.fs = xsync.NewMap[string, *fsEntry]()
			u.readTimeout = 5 * time.Second
			rec := &deadContentRecorder{}
			u.SetDeadContentHandler(rec.handler())
			if size, err := u.PrepareStream(id, sharedName); err != nil || size != 10 {
				t.Fatalf("PrepareStream before = %d, %v; want the first file", size, err)
			}

			missing := &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "no such article"}
			const readerSize = 2 * streamFirstChunkSize
			var once sync.Once
			reader := hookedReader{
				stubReaderAt: &stubReaderAt{data: make([]byte, readerSize), failFrom: tc.failFrom, failErr: missing},
				before: func() {
					once.Do(func() { _ = u.recordPermanentArticleFailure(id, nzb.FileID(0), missing) })
				},
			}
			entry := &fsEntry{fileID: nzb.FileID(0), generation: nzb.Generation, reader: reader, readerSize: readerSize}
			entry.readerOnce.Do(func() {})
			u.fs.Store(fsKey(id, sharedName), entry)

			err := u.Stream(context.Background(), id, sharedName, 0, readerSize-1, io.Discard)
			if !customerror.IsContentPermanentlyGone(err) {
				t.Fatalf("Stream error = %v, want permanently gone", err)
			}

			stored, err := store.GetNZB(id)
			if err != nil {
				t.Fatal(err)
			}
			if !stored.Files[0].IsDeleted || stored.Files[1].IsDeleted {
				t.Fatalf("marked dead = %t/%t, want only the file that was read", stored.Files[0].IsDeleted, stored.Files[1].IsDeleted)
			}
			for _, call := range rec.snapshot() {
				if call.filename != sharedName || call.dead != 1 || call.total != 2 {
					t.Errorf("dead-content call = %+v, want the bare name and 1 of 2", call)
				}
			}
			if _, ok := u.fs.Load(fsKey(id, sharedName)); ok {
				t.Error("the dead file's reader is still served under the shared name")
			}

			if err := u.IsFilePermanentlyFailed(id, sharedName); err != nil {
				t.Errorf("the live namesake is refused: %v", err)
			}
			if size, err := u.PrepareStream(id, sharedName); err != nil || size != 20 {
				t.Errorf("PrepareStream after = %d, %v; want the live file's 20 bytes", size, err)
			}
			if file, _, err := u.getFile(id, sharedName); err != nil || file.Segments[0].MessageID != "disc2@seg" {
				t.Errorf("getFile after = %+v, %v; want the live file", file, err)
			} else if err := u.preStreamChecks(file, stored.FileID(1)); err != nil {
				t.Errorf("the live file is refused: %v", err)
			}

			// Once the namesake dies too the name is dead, in memory and on disk.
			_ = u.recordPermanentArticleFailure(id, nzb.FileID(1), missing)
			if err := u.IsFilePermanentlyFailed(id, sharedName); !customerror.IsContentPermanentlyGone(err) {
				t.Errorf("with both files dead the name answers %v", err)
			}
			if _, err := u.PrepareStream(id, sharedName); !customerror.IsContentPermanentlyGone(err) {
				t.Errorf("with both files dead PrepareStream answers %v", err)
			}
		})
	}
}

// Marks written before file identities existed count for the one record that
// carries them, in both on-disk formats.
func TestLegacyDeletedMarkCountsForItsOwnFileOnly(t *testing.T) {
	encoders := map[string]func(*storage.NZB) ([]byte, error){
		"v2": encodeNZBV2,
		"protobuf": func(nzb *storage.NZB) ([]byte, error) {
			pb := &NZBProto{Id: nzb.ID, Status: nzb.Status, IsBad: nzb.IsBad, TotalSize: nzb.TotalSize}
			for _, f := range nzb.Files {
				pb.Files = append(pb.Files, &NZBFileProto{
					Name: f.Name, InternalPath: f.InternalPath, Size: f.Size, IsDeleted: f.IsDeleted,
					Segments: []*NZBSegmentProto{{Number: 1, MessageId: f.Segments[0].MessageID, Bytes: f.Size}},
				})
			}
			return proto.Marshal(pb)
		},
	}
	cases := []struct {
		name    string
		deleted [2]bool
		serves  string // "" when the name is dead
	}{
		{"none", [2]bool{false, false}, "disc1@seg"},
		{"first", [2]bool{true, false}, "disc2@seg"},
		{"second", [2]bool{false, true}, "disc1@seg"},
		{"both", [2]bool{true, true}, ""},
	}
	for format, encode := range encoders {
		for _, tc := range cases {
			t.Run(format+"/"+tc.name, func(t *testing.T) {
				const id = "legacy-two-discs"
				nzb := twoDiscNZB(id, namesakeShapes["paths differ"])
				nzb.Files[0].IsDeleted, nzb.Files[1].IsDeleted = tc.deleted[0], tc.deleted[1]
				if tc.deleted[0] || tc.deleted[1] {
					nzb.IsBad, nzb.Status = true, NZBStatusFailed
				}
				blob, err := encode(nzb)
				if err != nil {
					t.Fatal(err)
				}
				store := newTestNZBStorage(t)
				if err := os.WriteFile(store.metaFilePath(id), blob, 0o644); err != nil {
					t.Fatal(err)
				}
				u := newTestUsenet(store)

				ids, sampleErr := store.SampleFileMessageIDs(id, sharedName, 100)
				failedErr := u.IsFilePermanentlyFailed(id, sharedName)
				_, prepareErr := u.PrepareStream(id, sharedName)
				if tc.serves == "" {
					if !errors.Is(sampleErr, ErrFilePermanentlyFailed) || failedErr == nil || prepareErr == nil {
						t.Fatalf("a dead name answered sample=%v failed=%v prepare=%v", sampleErr, failedErr, prepareErr)
					}
					return
				}
				if sampleErr != nil || len(ids) != 1 || ids[0] != tc.serves {
					t.Errorf("sampled %v, %v; want %s", ids, sampleErr, tc.serves)
				}
				if failedErr != nil || prepareErr != nil {
					t.Errorf("a servable name is refused: failed=%v prepare=%v", failedErr, prepareErr)
				}
				if file, _, err := u.getFile(id, sharedName); err != nil || file.Segments[0].MessageID != tc.serves {
					t.Errorf("getFile = %+v, %v; want %s", file, err, tc.serves)
				}
			})
		}
	}
}

// A size corrected while the archives were still being parsed survives
// completion for each namesake, matched by its segments.
func TestCompletionKeepsEachNamesakesCorrectedSize(t *testing.T) {
	const id = "complete-two-discs"
	store := newTestNZBStorage(t)
	nzb := twoDiscNZB(id, namesakeShapes["paths differ"])
	mustAddNZB(t, store, nzb)
	parsed := twoDiscNZB(id, namesakeShapes["paths differ"])
	parsed.Generation = nzb.Generation
	if err := store.reconcileFileSize(id, sharedName, 7); err != nil {
		t.Fatal(err)
	}
	u := newTestUsenet(store)
	if err := u.markAsCompleted(parsed); err != nil {
		t.Fatalf("markAsCompleted: %v", err)
	}
	got, err := store.GetNZB(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Files[0].Size != 7 || got.Files[1].Size != 20 || got.TotalSize != 27 {
		t.Fatalf("sizes = %d/%d total %d, want 7/20 total 27", got.Files[0].Size, got.Files[1].Size, got.TotalSize)
	}
}
