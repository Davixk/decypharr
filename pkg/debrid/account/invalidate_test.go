package account

import (
	"context"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// sequenceFetcher mints a new URL on every call, so a test can tell a cached
// answer from a fresh mint.
func sequenceFetcher(urls ...string) (LinkFetcher, *int) {
	calls := 0
	return func(_ context.Context, acc *Account, _ string, file *types.File) (types.DownloadLink, error) {
		url := urls[min(calls, len(urls)-1)]
		calls++
		return types.DownloadLink{
			Debrid: acc.Debrid, Token: acc.Token, Filename: file.Name, Link: file.Link, DownloadLink: url,
		}, nil
	}, &calls
}

// 🔴 INVALIDATION MUST WORK WHATEVER TOKEN THE PROVIDER STAMPED.
//
// AllDebrid, TorBox and DebridLink stamp a minted link with the MAIN API key,
// not the download key of the account that minted it. With separate download
// keys, a token lookup finds no account and the cache entry the CDN already
// refused survives the "delete", so the next read is served the same dead URL.
func TestDeleteDownloadLinkForgetsTheCachedURLEvenWhenTheTokenNamesNoAccount(t *testing.T) {
	m := newTestManager("download-key")
	fetch, calls := sequenceFetcher("https://cdn.example/dead", "https://cdn.example/fresh")

	dead, err := m.GetDownloadLink(context.Background(), "t1", testFile(), fetch)
	if err != nil {
		t.Fatalf("first mint: %v", err)
	}
	dead.Token = "main-api-key" // what those providers actually stamp

	_ = m.DeleteDownloadLink(dead, nil)

	fresh, err := m.GetDownloadLink(context.Background(), "t1", testFile(), fetch)
	if err != nil {
		t.Fatalf("second mint: %v", err)
	}
	if fresh.DownloadLink != "https://cdn.example/fresh" || *calls != 2 {
		t.Fatalf("after deleting the refused URL the cache served %q (%d mints); want a fresh mint",
			fresh.DownloadLink, *calls)
	}
}

// Invalidating a refused URL must not throw away a FRESHER URL another reader
// already minted for the same file. The cache is keyed by file link, so an
// unconditional delete would.
func TestDeleteDownloadLinkKeepsANewerURLForTheSameFile(t *testing.T) {
	m := newTestManager("key")
	fetch, calls := sequenceFetcher("https://cdn.example/old", "https://cdn.example/new")

	old, _ := m.GetDownloadLink(context.Background(), "t1", testFile(), fetch)
	_ = m.DeleteDownloadLink(old, nil)
	newer, _ := m.GetDownloadLink(context.Background(), "t1", testFile(), fetch)
	if newer.DownloadLink != "https://cdn.example/new" {
		t.Fatalf("setup: re-mint returned %q", newer.DownloadLink)
	}

	// A late invalidation of the OLD url, from a reader that was still using it.
	_ = m.DeleteDownloadLink(old, nil)

	got, _ := m.GetDownloadLink(context.Background(), "t1", testFile(), fetch)
	if got.DownloadLink != "https://cdn.example/new" || *calls != 2 {
		t.Fatalf("a late invalidation of the old URL evicted the newer one: got %q after %d mints", got.DownloadLink, *calls)
	}
}
