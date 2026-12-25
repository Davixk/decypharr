package rar

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"hash/crc32"
	"slices"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/crypto"
	"github.com/sirrobot01/decypharr/pkg/usenet/archive"
)

// The length of an encrypted header includes its padding, and its size field
// lies in the first block. One that is off by a block lost the volume.
func TestEncryptedHeaderSizes(t *testing.T) {
	salt, iv := bytes.Repeat([]byte{7}, 16), bytes.Repeat([]byte{9}, 16)
	block, err := aes.NewCipher(crypto.DeriveKeys([]byte("secret"), salt, 0).Key)
	if err != nil {
		t.Fatal(err)
	}
	header := func(fields ...byte) []byte {
		sized := append(binary.AppendUvarint(nil, uint64(len(fields))), fields...)
		return append(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(sized)), sized...)
	}
	encrypted := func(fields ...byte) []byte {
		h := header(fields...)
		h = append(h, make([]byte, -len(h)&15)...)
		cipher.NewCBCEncrypter(block, iv).CryptBlocks(h, h)
		return slices.Concat(iv, h)
	}
	data := []byte("the data of the file")
	sizes := map[int]bool{}
	for n := range 150 {
		name := strings.Repeat("n", n+1)
		file := append([]byte{head5File, flag5Data, byte(len(data)), 0, byte(len(data)), 0, 0, 1}, binary.AppendUvarint(nil, uint64(len(name)))...)
		file = append(file, name...)
		sizes[len(header(file...))&15] = true
		before := slices.Concat([]byte(sig5), header(append([]byte{head5Crypt, 0, 0, 0, 0}, salt...)...), encrypted(head5Main, 0, 0), encrypted(file...))
		all := slices.Concat(before, data, encrypted(head5End, 0, 0))

		entries, err := List(bytes.NewReader(all), []archive.Volume{{Name: "a.rar", Size: int64(len(all))}}, "secret")
		if err != nil {
			t.Fatalf("name of %d bytes: %v", len(name), err)
		}
		want := []archive.Range{{Offset: int64(len(before)), Length: int64(len(data))}}
		if len(entries) != 1 || entries[0].Path != name || !slices.Equal(entries[0].Ranges, want) {
			t.Fatalf("name of %d bytes: %+v, want ranges %v", len(name), entries, want)
		}
	}
	if len(sizes) != 16 {
		t.Fatalf("tested %d of 16 header sizes", len(sizes))
	}
}
