package usenet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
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

// Whatever an entry holds a file under, a failed read marks that file, every key
// of it stops serving, and no other file starts to answer for it.
func TestADeadFileIsRefusedAndItsNamesakeServes(t *testing.T) {
	missing := &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "no such article"}
	for shape, paths := range namesakeShapes {
		for _, failFrom := range []int64{0, streamFirstChunkSize} { // the first chunk, or mid-stream
			for _, bareName := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/from %d/bare name %t", shape, failFrom, bareName), func(t *testing.T) {
					const id = "two-discs"
					store := newTestNZBStorage(t)
					nzb := twoDiscNZB(id, paths)
					mustAddNZB(t, store, nzb)
					u := newTestUsenet(store)
					u.fs = xsync.NewMap[string, *fsEntry]()
					u.readTimeout = 5 * time.Second
					rec := &deadContentRecorder{}
					u.SetDeadContentHandler(rec.handler())
					ids := nzb.FileIDs()
					firstKeys := []string{ids[0], sharedName}
					key := ids[0]
					if bareName {
						key = sharedName
					}

					const readerSize = 2 * streamFirstChunkSize
					for _, ref := range firstKeys {
						if size, err := u.PrepareStream(id, ref); err != nil || size != 10 {
							t.Fatalf("PrepareStream(%q) = %d, %v; want the first file", ref, size, err)
						}
						entry := &fsEntry{generation: nzb.Generation, readerSize: readerSize, reader: &stubReaderAt{
							data: make([]byte, readerSize), failFrom: failFrom, failErr: missing,
						}}
						entry.readerOnce.Do(func() {})
						u.fs.Store(fsKey(id, ref), entry)
					}

					for range 2 {
						err := u.Stream(context.Background(), id, key, 0, readerSize-1, io.Discard)
						if !customerror.IsContentPermanentlyGone(err) {
							t.Fatalf("Stream error = %v, want permanently gone", err)
						}
					}
					stored, err := store.GetNZB(id)
					if err != nil {
						t.Fatal(err)
					}
					if !stored.Files[0].IsDeleted || stored.Files[1].IsDeleted {
						t.Fatalf("marked dead = %t/%t, want only the file that was read", stored.Files[0].IsDeleted, stored.Files[1].IsDeleted)
					}
					calls := rec.snapshot()
					if len(calls) == 0 {
						t.Error("the dead read was not reported")
					}
					for _, call := range calls {
						// The sweep records its own sightings under the entry's key too.
						if call.filename != key || call.dead != 1 || call.total != 2 {
							t.Errorf("dead-content call = %+v, want key %q and 1 of 2", call, key)
						}
					}

					for _, ref := range firstKeys {
						if _, ok := u.fs.Load(fsKey(id, ref)); ok {
							t.Errorf("the dead file's reader is still cached under %q", ref)
						}
						if _, ok := u.failedFiles.Load(fsKey(id, ref)); !ok {
							t.Errorf("%q is not remembered as dead", ref)
						}
						if err := u.IsFilePermanentlyFailed(id, ref); !customerror.IsContentPermanentlyGone(err) {
							t.Errorf("%q answers %v, want permanently gone", ref, err)
						}
						if size, err := u.PrepareStream(id, ref); err == nil {
							t.Errorf("%q now serves another file of %d bytes", ref, size)
						}
						if file, err := u.getFile(id, ref); err == nil {
							t.Errorf("%q now serves %s", ref, file.Segments[0].MessageID)
						}
					}

					if err := u.IsFilePermanentlyFailed(id, ids[1]); err != nil {
						t.Errorf("the live namesake is refused: %v", err)
					}
					if size, err := u.PrepareStream(id, ids[1]); err != nil || size != 20 {
						t.Errorf("PrepareStream(%q) = %d, %v; want its 20 bytes", ids[1], size, err)
					}
					file, err := u.getFile(id, ids[1])
					if err != nil || file.Segments[0].MessageID != "disc2@seg" {
						t.Fatalf("getFile(%q) = %+v, %v", ids[1], file, err)
					}
					if err := u.preStreamChecks(file, ids[1]); err != nil {
						t.Errorf("the live namesake is refused: %v", err)
					}
				})
			}
		}
	}
}

// The second file's failure must not touch the bare name, which is the first's.
func TestTheSecondFilesFailureLeavesTheSharedNameServing(t *testing.T) {
	const id = "second-disc"
	store := newTestNZBStorage(t)
	nzb := twoDiscNZB(id, namesakeShapes["paths differ"])
	mustAddNZB(t, store, nzb)
	u := newTestUsenet(store)
	_ = u.recordPermanentArticleFailure(id, nzb.FileIDs()[1], errors.New("430"))
	if err := u.IsFilePermanentlyFailed(id, sharedName); err != nil {
		t.Errorf("the shared name is refused: %v", err)
	}
	if size, err := u.PrepareStream(id, sharedName); err != nil || size != 10 {
		t.Errorf("PrepareStream = %d, %v; want the first file", size, err)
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
		serves  string // what the shared name serves, "" when it is dead
	}{
		{"none", [2]bool{false, false}, "disc1@seg"},
		{"first", [2]bool{true, false}, ""},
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
				if file, err := u.getFile(id, sharedName); err != nil || file.Segments[0].MessageID != tc.serves {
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
