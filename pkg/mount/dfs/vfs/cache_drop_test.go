package vfs

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/buffer"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/mount/dfs/vfs/ranges"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// addCachedFile puts a file with cached contents into c, in memory and on disk.
func addCachedFile(t *testing.T, c *Cache, entry, name string) *CacheItem {
	t.Helper()
	path := filepath.Join(c.config.CacheDir, entry, name)
	writeCachedFile(t, path)
	buf, err := c.pool.NewBuffer(buffer.Config{DiskPath: path, TotalSize: 1024})
	if err != nil {
		t.Fatal(err)
	}
	item := &CacheItem{cache: c, key: buildCacheKey(entry, name), buf: buf, metaPath: path + ".json", info: cachedInfo()}
	c.items.Store(item.key, item)
	c.itemCount.Add(1)
	return item
}

func cachedInfo() ItemInfo {
	return ItemInfo{Size: 1024, Rs: ranges.Ranges{{Pos: 0, Size: 9}}, ATime: time.Now()}
}

func writeCachedFile(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	info, err := json.Marshal(cachedInfo())
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{path: []byte("old bytes"), path + ".json": info} {
		if err := os.WriteFile(name, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func cachedOnDisk(c *Cache, entry, name string) bool {
	path := filepath.Join(c.config.CacheDir, entry, name)
	_, data := os.Stat(path)
	_, meta := os.Stat(path + ".json")
	return data == nil || meta == nil
}

func newDropTestCache(t *testing.T) *Cache {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	c := newTestCache(t.TempDir())
	c.ctx = context.Background()
	c.manager = manager.New()
	t.Cleanup(func() { _ = c.manager.Stop() })
	if err := c.manager.Storage().AddOrUpdate(&storage.Entry{
		Protocol: config.ProtocolNZB, InfoHash: "release", Name: "Release", OriginalFilename: "Release", AddedOn: time.Unix(1_700_000_000, 0),
		Files: map[string]*storage.File{"open.mkv": {Name: "open.mkv", Size: 1024, InfoHash: "release"}},
	}); err != nil {
		t.Fatal(err)
	}
	c.pool = buffer.NewPool(buffer.PoolConfig{Name: "test"})
	t.Cleanup(func() { _ = c.pool.Close() })
	return c
}

func TestDropEntryForgetsOneFolder(t *testing.T) {
	c := newDropTestCache(t)
	idle := addCachedFile(t, c, "Release", "idle.mkv")
	other := addCachedFile(t, c, "Release 2", "idle.mkv")
	// Cached before a restart: nothing in memory knows it.
	writeCachedFile(t, filepath.Join(c.config.CacheDir, "Release", "restart.mkv"))

	if open := c.DropEntry("Release"); open != 0 {
		t.Errorf("open = %d, want 0", open)
	}
	if _, ok := c.items.Load(idle.key); ok || cachedOnDisk(c, "Release", "idle.mkv") {
		t.Error("the idle file is still cached")
	}
	if _, err := idle.buf.WriteAt([]byte{1}, 0); !errors.Is(err, buffer.ErrClosed) {
		t.Errorf("the buffer of the idle file is not closed: %v", err)
	}
	if cachedOnDisk(c, "Release", "restart.mkv") {
		t.Error("the file that was only on disk is still cached")
	}
	if _, ok := c.items.Load(other.key); !ok || !cachedOnDisk(c, "Release 2", "idle.mkv") || c.itemCount.Load() != 1 {
		t.Error("another folder lost its cache")
	}
	if open := c.DropEntry("Never Cached"); open != 0 {
		t.Errorf("open = %d for a folder without cache", open)
	}
}

// An open file goes on with what it has. Nobody may get it after that.
func TestDropEntryForgetsAnOpenFileOnceClosed(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(*testing.T, *Cache, *CacheItem)
	}{
		{"cleanup", func(t *testing.T, c *Cache, _ *CacheItem) {
			c.cleanupItems(time.Now(), false)
			if cachedOnDisk(c, "Release", "open.mkv") {
				t.Error("the stale contents are still on disk")
			}
		}},
		{"next open", func(t *testing.T, c *Cache, item *CacheItem) {
			got, err := c.GetItem("Release", "open.mkv", 1024)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = got.Close() })
			if got == item || got.info.Rs.Size() != 0 {
				t.Errorf("the next reader got the stale contents: %+v", got.info)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newDropTestCache(t)
			item := addCachedFile(t, c, "Release", "open.mkv")
			if !item.Open() {
				t.Fatal("cannot open the item")
			}
			if open := c.DropEntry("Release"); open != 1 {
				t.Errorf("open = %d, want 1", open)
			}
			if _, err := item.buf.WriteAt([]byte{1}, 0); err != nil || !cachedOnDisk(c, "Release", "open.mkv") {
				t.Fatalf("the open file lost its cache: %v", err)
			}
			item.Release()
			tc.drop(t, c, item)
			if got, ok := c.items.Load(item.key); ok && got == item {
				t.Error("the stale item is still cached")
			}
			if _, err := item.buf.WriteAt([]byte{1}, 0); !errors.Is(err, buffer.ErrClosed) {
				t.Errorf("the stale buffer is not closed: %v", err)
			}
		})
	}
}
