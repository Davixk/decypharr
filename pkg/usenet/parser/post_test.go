package parser

import (
	"context"
	"fmt"
	"html"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// posted is one file of a post. Name appears in the subject and in the yEnc
// header.
type posted struct {
	name string
	data []byte
}

// post is an in-memory Usenet post whose articles can be made to fail.
type post struct {
	*memBackend
	nzb         []byte
	articleSize int

	mu     sync.Mutex
	faults map[string]error
	// onFetch runs before each article is fetched.
	onFetch func(id string)
}

// partID names an article by file name and part number, which starts at 1.
func partID(name string, part int) string { return fmt.Sprintf("%s-%d@post", name, part) }

func newPost(password string, articleSize int, files ...posted) *post {
	p := &post{memBackend: &memBackend{articles: map[string]article{}}, articleSize: articleSize, faults: map[string]error{}}
	var nzb strings.Builder
	nzb.WriteString(`<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`)
	if password != "" {
		fmt.Fprintf(&nzb, `<head><meta type="password">%s</meta></head>`, html.EscapeString(password))
	}
	for i, file := range files {
		parts := (len(file.data) + articleSize - 1) / articleSize
		fmt.Fprintf(&nzb, `<file poster="p" date="1700000000" subject="%s"><groups><group>alt.test</group></groups><segments>`,
			html.EscapeString(fmt.Sprintf(`[%d/%d] - "%s" yEnc (1/%d)`, i+1, len(files), file.name, parts)))
		for part := range parts {
			offset := part * articleSize
			body := file.data[offset:min(offset+articleSize, len(file.data))]
			p.articles[partID(file.name, part+1)] = article{body: body, meta: nntp.YencMetadata{
				Name: file.name, Size: int64(len(file.data)), Part: int64(part + 1), Total: int64(parts),
				Offset: int64(offset), PartSize: int64(len(body)), Begin: int64(offset + 1), End: int64(offset + len(body)),
			}}
			fmt.Fprintf(&nzb, `<segment bytes="%d" number="%d">%s</segment>`, len(body)+len(body)/32+128, part+1, partID(file.name, part+1))
		}
		nzb.WriteString(`</segments></file>`)
	}
	nzb.WriteString(`</nzb>`)
	p.nzb = []byte(nzb.String())
	return p
}

// fail makes the given articles answer with err.
func (p *post) fail(err error, ids ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, id := range ids {
		p.faults[id] = err
	}
}

func (p *post) fault(id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.faults[id]
}

func (p *post) Fetch(ctx context.Context, id string) ([]byte, *nntp.YencMetadata, error) {
	if p.onFetch != nil {
		p.onFetch(id)
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := p.fault(id); err != nil {
		return nil, nil, err
	}
	return p.memBackend.Fetch(ctx, id)
}

func (p *post) Stat(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.fault(id); err != nil {
		return err
	}
	return p.memBackend.Stat(ctx, id)
}

func (p *post) parser(t *testing.T) *NZBParser {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	_ = config.Get()
	return NewParserWithSource(newArticleBroker(p, 4, 32<<20), 4, zerolog.Nop())
}
