package config

import (
	"encoding/json"
	"testing"
)

func TestStreamBufferSettings(t *testing.T) {
	for _, tc := range []struct {
		json     string
		wantDisk bool
		want     int64
		wantErr  bool
	}{
		{`{}`, false, 0, false},
		{`{"disk_buffer": true, "buffer_disk_limit": "4GB"}`, true, 4 << 30, false},
		{`{"buffer_disk_limit": "0"}`, false, 0, false},
		{`{"buffer_disk_limit": "4 bananas"}`, false, 0, true},
	} {
		var usenet Usenet
		if err := json.Unmarshal([]byte(tc.json), &usenet); err != nil {
			t.Fatal(err)
		}
		limit, err := usenet.BufferDiskLimitBytes()
		if usenet.DiskBuffer != tc.wantDisk || limit != tc.want || (err != nil) != tc.wantErr {
			t.Errorf("%s: disk_buffer %v, limit %d, error %v", tc.json, usenet.DiskBuffer, limit, err)
		}
	}
}
