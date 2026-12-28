package testutil

import (
	"bufio"
	"fmt"
	"hash/crc32"
	"html"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// PostedFile is one file of a post. Name appears in the subject and in the yEnc
// header.
type PostedFile struct {
	Name string
	Data []byte
}

// NewsServer is an NNTP server that serves whole posts. Every article exists until
// Fail says otherwise.
type NewsServer struct {
	Host string
	Port int

	listener net.Listener
	mu       sync.Mutex
	articles map[string]string
	faults   map[string]*newsFault
	conns    map[net.Conn]struct{}
	wg       sync.WaitGroup
}

type newsFault struct {
	after int
	reply func() string
}

func NewNewsServer(t *testing.T) *NewsServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for news server: %v", err)
	}
	host, portText, _ := net.SplitHostPort(listener.Addr().String())
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse news server port: %v", err)
	}
	s := &NewsServer{Host: host, Port: port, listener: listener,
		articles: map[string]string{}, faults: map[string]*newsFault{}, conns: map[net.Conn]struct{}{}}
	s.wg.Go(func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Go(func() { s.serve(conn) })
		}
	})
	t.Cleanup(s.Close)
	return s
}

// Close drops every connection and refuses new ones.
func (s *NewsServer) Close() {
	_ = s.listener.Close()
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// ArticleID names an article by file name and part number, which starts at 1.
func ArticleID(name string, part int) string { return fmt.Sprintf("%s-%d@post", name, part) }

// Post publishes files in articles of articleSize bytes and returns their NZB.
//
// The message IDs come from the file names, and the parser caches articles by ID. So
// other data for the same parser needs another name.
func (s *NewsServer) Post(articleSize int, files ...PostedFile) []byte {
	var nzb strings.Builder
	nzb.WriteString(`<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`)
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, file := range files {
		parts := (len(file.Data) + articleSize - 1) / articleSize
		fmt.Fprintf(&nzb, `<file poster="p" date="1700000000" subject="%s"><groups><group>alt.test</group></groups><segments>`,
			html.EscapeString(fmt.Sprintf(`[%d/%d] - "%s" yEnc (1/%d)`, i+1, len(files), file.Name, parts)))
		for part := range parts {
			offset := part * articleSize
			body := file.Data[offset:min(offset+articleSize, len(file.Data))]
			id := ArticleID(file.Name, part+1)
			s.articles[id] = "222 0 <" + id + ">\r\n" + yEnc(body, file.Name, part+1, len(file.Data), offset) + ".\r\n"
			fmt.Fprintf(&nzb, `<segment bytes="%d" number="%d">%s</segment>`, len(body), part+1, id)
		}
		nzb.WriteString(`</segments></file>`)
	}
	nzb.WriteString(`</nzb>`)
	return []byte(nzb.String())
}

// Fail makes the body of an article answer with a reply once it was served after
// times. An empty reply drops the connection. reply may block.
func (s *NewsServer) Fail(id string, after int, reply func() string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults[id] = &newsFault{after: after, reply: reply}
}

// Reply is a constant answer for Fail.
func Reply(line string) func() string { return func() string { return line } }

func (s *NewsServer) body(id string) string {
	s.mu.Lock()
	article, ok := s.articles[id]
	fault := s.faults[id]
	failing := fault != nil && fault.after <= 0
	if fault != nil {
		fault.after--
	}
	s.mu.Unlock()
	if failing {
		line := fault.reply()
		if line == "" {
			return ""
		}
		return line + "\r\n"
	}
	if !ok {
		return "430 no such article\r\n"
	}
	return article
}

func (s *NewsServer) serve(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()
	if _, err := conn.Write([]byte("200 ready\r\n")); err != nil {
		return
	}
	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		command, argument, _ := strings.Cut(scanner.Text(), " ")
		reply := "500 unknown command\r\n"
		switch strings.ToUpper(command) {
		case "STAT":
			reply = "223 0 " + argument + "\r\n"
		case "BODY":
			reply = s.body(strings.Trim(argument, "<>"))
		case "DATE":
			reply = "111 20260718000000\r\n"
		}
		if reply == "" {
			return
		}
		if _, err := conn.Write([]byte(reply)); err != nil {
			return
		}
	}
}

func yEnc(data []byte, name string, part, size, offset int) string {
	var out strings.Builder
	fmt.Fprintf(&out, "=ybegin part=%d line=128 size=%d name=%s\r\n=ypart begin=%d end=%d\r\n", part, size, name, offset+1, offset+len(data))
	col := 0
	for _, b := range data {
		b += 42
		if b == 0 || b == '\n' || b == '\r' || b == '=' || b == '.' {
			out.WriteByte('=')
			b += 64
			col++
		}
		out.WriteByte(b)
		if col++; col >= 128 {
			out.WriteString("\r\n")
			col = 0
		}
	}
	if col > 0 {
		out.WriteString("\r\n")
	}
	fmt.Fprintf(&out, "=yend size=%d part=%d pcrc32=%08x\r\n", len(data), part, crc32.ChecksumIEEE(data))
	return out.String()
}
