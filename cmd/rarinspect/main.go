//go:build rarinspect

// Command rarinspect reports what is inside a RAR archive from a slice of its
// bytes on stdin, and whether decypharr's RealDebrid unpacker
// (pkg/debrid/common/rar) would map each entry to a byte range. It never
// downloads anything itself and never needs credentials: feed it a range of
// the archive fetched by someone who has the link.
//
// Read-only diagnostics, excluded from every normal build by its build tag:
//
//	go build -tags rarinspect -o /tmp/rarinspect ./cmd/rarinspect
//
//	# head of the archive: format, archive flags, first entries
//	curl -s -r 0-1048575 "$URL" | /tmp/rarinspect
//
//	# a later header: rarinspect prints its offset as "next_header"
//	curl -s -r "$OFF-$((OFF+65535))" "$URL" | /tmp/rarinspect -at "$OFF" -format rar4
package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/sirrobot01/decypharr/pkg/debrid/common/rar"
)

var (
	sig4 = []byte("Rar!\x1a\x07\x00")
	sig5 = []byte("Rar!\x1a\x07\x01\x00")
)

// window serves stdin's bytes as archive offsets [base, base+len).
type window struct {
	base int64
	data []byte
}

func (w window) ReadAt(p []byte, off int64) (int, error) {
	if off < w.base {
		return 0, fmt.Errorf("offset %d is before this slice (starts at %d)", off, w.base)
	}
	i := off - w.base
	if i >= int64(len(w.data)) {
		return 0, io.EOF
	}
	n := copy(p, w.data[i:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (w window) end() int64 { return w.base + int64(len(w.data)) }

func main() {
	at := flag.Int64("at", 0, "archive offset of the first byte on stdin (0 = start of the archive)")
	format := flag.String("format", "", "rar4 or rar5; required with -at, detected from the signature otherwise")
	flag.Parse()

	data, err := io.ReadAll(os.Stdin)
	if err != nil {
		fail("read stdin: %v", err)
	}
	w := window{base: *at, data: data}
	fmt.Printf("slice\toffset=%d\tbytes=%d\n", w.base, len(data))

	pos := w.base
	switch {
	case *at != 0:
		if *format != "rar4" && *format != "rar5" {
			fail("-at needs -format rar4 or -format rar5")
		}
	default:
		i5, i4 := bytes.Index(data, sig5), bytes.Index(data, sig4)
		switch {
		case i5 >= 0 && (i4 < 0 || i5 <= i4):
			*format = "rar5"
			pos = int64(i5 + len(sig5))
			fmt.Printf("format\tRAR5\tsignature_at=%d\n", i5)
		case i4 >= 0:
			*format = "rar4"
			fmt.Printf("format\tRAR4\tsignature_at=%d\n", i4)
		default:
			fail("no RAR signature in these %d bytes: not a RAR archive, or not its start", len(data))
		}
	}

	if *format == "rar5" {
		fmt.Println("decypharr_reader\tcannot open RAR5: no entry would be mapped (falls back to the whole-archive .rar)")
		walk5(w, pos)
		return
	}
	inspect4(w, *at)
}

// inspect4 lists entries with the production reader itself, so its verdict is
// exactly what RealDebrid unpacking would do.
func inspect4(w window, at int64) {
	var reader *rar.Reader
	if at == 0 {
		var err error
		reader, err = rar.NewReaderAt(w)
		if err != nil {
			fail("decypharr reader refused the archive: %v", err)
		}
		fmt.Printf("archive_header_end\t%d\n", reader.HeaderEndPos)
		mainHead := make([]byte, 7)
		if _, err := w.ReadAt(mainHead, reader.Marker+int64(len(sig4))); err == nil {
			flags := binary.LittleEndian.Uint16(mainHead[3:5])
			fmt.Printf("main\tvolume=%t\tsolid=%t\theaders_encrypted=%t\n", flags&0x01 != 0, flags&0x08 != 0, flags&0x80 != 0)
			if flags&0x80 != 0 {
				fmt.Println("encryption_header\theaders are encrypted: entries cannot be listed without the password")
				return
			}
		}
	} else {
		reader = &rar.Reader{File: w, ChunkSize: rar.HttpChunkSize, HeaderEndPos: at}
	}
	files, err := reader.GetFiles()
	if err != nil {
		fmt.Printf("warning\theader walk stopped: %v\n", err)
	}
	next := reader.HeaderEndPos
	for _, f := range files {
		verdict := "yes"
		if err := f.Streamable(); err != nil {
			verdict = "NO (" + err.Error() + ")"
		}
		fmt.Printf("entry\tname=%q\tsize=%d\tpacked=%d\tmethod=0x%02x\tstored=%t\tencrypted=%t\tsplit_before=%t\tsplit_after=%t\tdir=%t\tdata=%d-%d\tdecypharr_would_map=%s\n",
			f.Path, f.Size, f.CompressedSize, f.Method, f.Method == rar.MethodStore, f.Encrypted,
			f.SplitBefore, f.SplitAfter, f.IsDirectory, f.DataOffset, f.DataOffset+f.CompressedSize-1, verdict)
		next = f.NextOffset
	}
	reportNext(w, next, func(b []byte) bool { return len(b) >= 3 && b[2] == rar.BlockEnd })
}

func reportNext(w window, next int64, isEnd func([]byte) bool) {
	if next+7 <= w.end() {
		head := make([]byte, 7)
		if _, err := w.ReadAt(head, next); err == nil && isEnd(head) {
			fmt.Printf("end_of_archive\t%d\n", next)
			return
		}
	}
	if next >= w.end() {
		fmt.Printf("next_header\t%d\t(outside this slice: fetch bytes %d-%d and rerun with -at %d)\n", next, next, next+65535, next)
		return
	}
	fmt.Printf("next_header\t%d\n", next)
}

// walk5 is a minimal RAR5 header walk (format: rarlab.com/technote.htm),
// enough to say whether a RAR5-capable reader could serve each entry from its
// packed bytes. decypharr's reader does not read RAR5 at all.
func walk5(w window, pos int64) {
	for {
		pre := make([]byte, 4+3)
		n, _ := w.ReadAt(pre, pos)
		if n < 5 {
			reportNext(w, pos, func([]byte) bool { return false })
			return
		}
		headerSize, vlen := binary.Uvarint(pre[4:n])
		if vlen <= 0 || headerSize == 0 || headerSize > 2<<20 {
			fail("bad RAR5 header size at %d", pos)
		}
		bodyAt := pos + 4 + int64(vlen)
		body := make([]byte, headerSize)
		if n, _ := w.ReadAt(body, bodyAt); uint64(n) < headerSize {
			reportNext(w, pos, func([]byte) bool { return false })
			return
		}
		f := fields{b: body}
		htype, hflags := f.vint(), f.vint()
		var extraSize, dataSize uint64
		if hflags&0x01 != 0 {
			extraSize = f.vint()
		}
		if hflags&0x02 != 0 {
			dataSize = f.vint()
		}
		dataAt := bodyAt + int64(headerSize)
		next := dataAt + int64(dataSize)

		switch htype {
		case 1:
			aflags := f.vint()
			fmt.Printf("main\tvolume=%t\tsolid=%t\tlocked=%t\n", aflags&0x01 != 0, aflags&0x04 != 0, aflags&0x10 != 0)
		case 4:
			fmt.Println("encryption_header\theaders are encrypted: entries cannot be listed without the password")
			return
		case 5:
			fmt.Printf("end_of_archive\t%d\n", pos)
			return
		case 2, 3:
			fileFlags := f.vint()
			unpacked := f.vint()
			f.vint() // attributes
			if fileFlags&0x02 != 0 {
				f.skip(4)
			}
			if fileFlags&0x04 != 0 {
				f.skip(4)
			}
			comp := f.vint()
			f.vint() // host OS
			name := string(f.next(f.vint()))
			encrypted := false
			if extraSize > 0 && extraSize <= uint64(len(body)) {
				x := fields{b: body[uint64(len(body))-extraSize:]}
				for len(x.b) > 0 && x.err == nil {
					size := x.vint()
					rec := fields{b: x.next(size)}
					if rec.vint() == 0x01 {
						encrypted = true
					}
				}
			}
			if f.err != nil {
				fail("truncated RAR5 file header at %d", pos)
			}
			kind := "entry"
			if htype == 3 {
				kind = "service"
			}
			stored := comp>>7&7 == 0
			splitBefore, splitAfter, dir := hflags&0x08 != 0, hflags&0x10 != 0, fileFlags&0x01 != 0
			fmt.Printf("%s\tname=%q\tsize=%d\tpacked=%d\tmethod=%d\tstored=%t\tsolid=%t\tencrypted=%t\tsplit_before=%t\tsplit_after=%t\tdir=%t\tdata=%d-%d\tdecypharr_would_map=NO (RAR5)\tservable_by_rar5_reader=%t\n",
				kind, name, unpacked, dataSize, comp>>7&7, stored, comp&0x40 != 0, encrypted,
				splitBefore, splitAfter, dir, dataAt, next-1,
				stored && !encrypted && !splitBefore && !splitAfter && !dir && unpacked == dataSize)
		default:
			fmt.Printf("header\ttype=%d\tat=%d\n", htype, pos)
		}
		if next <= pos {
			fail("RAR5 header at %d does not advance", pos)
		}
		pos = next
		if pos >= w.end() {
			reportNext(w, pos, func([]byte) bool { return false })
			return
		}
	}
}

type fields struct {
	b   []byte
	err error
}

func (f *fields) vint() uint64 {
	v, n := binary.Uvarint(f.b)
	if n <= 0 {
		f.err = errors.New("truncated vint")
		f.b = nil
		return 0
	}
	f.b = f.b[n:]
	return v
}

func (f *fields) next(n uint64) []byte {
	if n > uint64(len(f.b)) {
		f.err = errors.New("truncated field")
		f.b = nil
		return nil
	}
	out := f.b[:n]
	f.b = f.b[n:]
	return out
}

func (f *fields) skip(n uint64) { f.next(n) }

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "rarinspect: "+format+"\n", args...)
	os.Exit(1)
}
