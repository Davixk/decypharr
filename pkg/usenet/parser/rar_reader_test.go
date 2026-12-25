package parser

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func payload(n int) []byte {
	out := make([]byte, n)
	state := uint32(n)
	for i := range out {
		state = state*1664525 + 1013904223
		out[i] = byte(state >> 24)
	}
	return out
}

func rar5Block(kind, dataSize int, body []byte) []byte {
	content := []byte{byte(kind), 0}
	if dataSize > 0 {
		content = binary.AppendUvarint([]byte{byte(kind), RAR5HeaderFlagDataArea}, uint64(dataSize))
	}
	content = append(content, body...)
	content = append(binary.AppendUvarint(nil, uint64(len(content))), content...)
	return append(binary.LittleEndian.AppendUint32(nil, crc32.ChecksumIEEE(content)), content...)
}

// The size field of an encrypted header counts neither itself nor the checksum.
// Without the former, one header in sixteen was read a block short and took its
// volume out of the set.
func TestEncryptedRAR5HeaderSizes(t *testing.T) {
	key, iv := payload(32), payload(16)
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	for size := range 40 {
		plain := rar5Block(RAR5HeaderTypeFile, 0, payload(size))
		header := append(plain, make([]byte, -len(plain)&15)...)
		encrypted := make([]byte, len(header))
		cipher.NewCBCEncrypter(block, iv).CryptBlocks(encrypted, header)
		stream := &rarReader{currentSegmentData: encrypted}
		got, n, _, err := (&RARParser{}).readAndDecryptRAR5Header(stream, key, iv)
		if err != nil {
			t.Fatalf("header with %d bytes: %v", size, err)
		}
		if n != len(encrypted) || !bytes.Equal(got.Data, payload(size)) {
			t.Fatalf("header with %d bytes: read %d of %d bytes, data %x", size, n, len(encrypted), got.Data)
		}
	}
}
