package manager

import (
	"context"
	"fmt"
	"testing"

	"github.com/sirrobot01/decypharr/internal/customerror"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// 🔴 A MAPPING MISMATCH IS OUR BOOKKEEPING, NEVER THE CONTENT.
//
// RealDebrid's mint now refuses a positional link that resolves to a different
// file (types.ErrProviderFileMappingMismatch) instead of serving the wrong
// bytes. The provider HOLDS the torrent. A probe that condemned on it would
// prune, and ARR-DELETE, content the provider still has, the same harm as the
// packed-RAR specimen. Inconclusive on both probe paths, even when the error
// also wraps something that would otherwise condemn.
func TestMappingMismatchIsNeverBroken(t *testing.T) {
	mismatch := fmt.Errorf("realdebrid: link for file.mkv resolved to other.mkv: %w", debridTypes.ErrProviderFileMappingMismatch)
	cases := map[string]error{
		"plain":               mismatch,
		"wrapped_with_gone":   fmt.Errorf("%w; %w", mismatch, customerror.NewContentGoneError(fmt.Errorf("404"))),
		"wrapped_with_hoster": fmt.Errorf("%w; %w", mismatch, customerror.HosterUnavailableError),
	}
	for name, linkErr := range cases {
		t.Run(name+"/unrestrict", func(t *testing.T) {
			client := &probeClient{linkErr: linkErr}
			_, r := newProbeFixture(t, client)
			entry := probeTorrentEntry("mismatch"+name, "Mismatch.Entry")
			res := r.probeTorrentFile(context.Background(), entry, entry.Files["file.mkv"], "file.mkv",
				fileResult{name: "file.mkv"}, RepairRunOptions{UnrestrictLink: true}, true, storage.HealthHealthy)
			if res.broken || res.healthy {
				t.Fatalf("mapping mismatch probed %+v, want inconclusive", res)
			}
			if res.reason != "provider_file_mapping_mismatch" {
				t.Fatalf("reason = %q, want provider_file_mapping_mismatch", res.reason)
			}
		})
		t.Run(name+"/payload", func(t *testing.T) {
			client := &probeClient{linkErr: linkErr}
			_, r := newProbeFixture(t, client)
			entry := probeTorrentEntry("payloadmismatch"+name, "Payload.Mismatch")
			res := r.verifyPayload(context.Background(), fileResult{name: "file.mkv"}, "provider",
				func(ctx context.Context) (int64, error) {
					return r.readTorrentPayload(ctx, entry, entry.Files["file.mkv"], "file.mkv", client)
				})
			if res.broken || res.healthy {
				t.Fatalf("mapping mismatch during the payload read probed %+v, want inconclusive", res)
			}
		})
	}
}
