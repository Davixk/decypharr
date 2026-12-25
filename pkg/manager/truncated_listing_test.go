package manager

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/alldebrid"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/debridlink"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/premiumize"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/realdebrid"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/torbox"
	"go.uber.org/ratelimit"
)

// parkFirst never grants its first token. realdebrid.New fetches the profile in
// the background; parked here, that fetch cannot reach the real API.
type parkFirst struct {
	taken  atomic.Bool
	parked chan struct{}
}

func (l *parkFirst) Take() time.Time {
	if l.taken.CompareAndSwap(false, true) {
		close(l.parked)
		select {}
	}
	return time.Now()
}

type listingProvider struct {
	name  string
	paged bool
	// connect returns the real client, pointed at host.
	connect func(t *testing.T, conf config.Debrid, host string) debrid.Client
	row     string // of the listing, with the hash and the numeric id
	page    string // around the rows
}

var listingProviders = []listingProvider{
	{
		name: "realdebrid", paged: true,
		connect: func(t *testing.T, conf config.Debrid, host string) debrid.Client {
			limiter := &parkFirst{parked: make(chan struct{})}
			c, err := realdebrid.New(conf, map[string]ratelimit.Limiter{"main": limiter})
			if err != nil {
				t.Fatal(err)
			}
			<-limiter.parked
			c.Host = host
			return c
		},
		row:  `{"hash":%q,"id":"%d","filename":"Movie.mkv","status":"downloaded","added":"2024-01-01T00:00:00Z"}`,
		page: `[%s]`,
	},
	{
		name: "torbox", paged: true,
		connect: func(t *testing.T, conf config.Debrid, host string) debrid.Client {
			c, err := torbox.New(conf, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.Host = host
			return c
		},
		row:  `{"hash":%q,"id":%d,"name":"Movie.mkv","download_finished":true,"download_state":"cached"}`,
		page: `{"success":true,"data":[%s]}`,
	},
	{
		name: "debridlink", paged: true,
		connect: func(t *testing.T, conf config.Debrid, host string) debrid.Client {
			c, err := debridlink.New(conf, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.Host = host
			return c
		},
		row:  `{"hashString":%q,"id":"%d","name":"Movie.mkv","status":100}`,
		page: `{"success":true,"value":[%s]}`,
	},
	{
		name: "alldebrid",
		connect: func(t *testing.T, conf config.Debrid, host string) debrid.Client {
			c, err := alldebrid.New(conf, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.Host = host
			return c
		},
		row:  `{"hash":%q,"id":%d,"filename":"Movie.mkv","statusCode":4}`,
		page: `{"status":"success","data":{"magnets":[%s]}}`,
	},
	{
		name: "premiumize",
		connect: func(t *testing.T, conf config.Debrid, host string) debrid.Client {
			c, err := premiumize.New(conf, nil)
			if err != nil {
				t.Fatal(err)
			}
			c.Host = host
			return c
		},
		row:  `{"src":"magnet:?xt=urn:btih:%s","id":"%d","name":"Movie.mkv","status":"running"}`,
		page: `{"status":"success","transfers":[%s]}`,
	},
}

type listingReply struct {
	status int
	body   string
}

// A listing that did not arrive whole says nothing about what it leaves out.
// The refresh removes the placement of every entry a listing leaves out, and
// the mass-removal guard does not see a batch as small as this one.
func TestAnIncompleteListingRemovesNothing(t *testing.T) {
	first, second := strings.Repeat("a", 40), strings.Repeat("b", 40)
	for _, p := range listingProviders {
		rowA, rowB := fmt.Sprintf(p.row, first, 1), fmt.Sprintf(p.row, second, 2)
		whole := fmt.Sprintf(p.page, rowA+","+rowB)
		empty := fmt.Sprintf(p.page, "")

		cases := map[string][]listingReply{
			"cut at the start":      {{200, whole[:1]}},
			"cut after the first":   {{200, whole[:strings.Index(whole, rowB)]}},
			"cut inside the second": {{200, whole[:strings.Index(whole, rowB)+20]}},
			"cut at the end":        {{200, whole[:len(whole)-1]}},
			"no body":               {{200, ""}},
			"no list in the reply":  {{200, `{"success":true,"status":"success"}`}},
		}
		if p.paged {
			pageA, pageB := fmt.Sprintf(p.page, rowA), fmt.Sprintf(p.page, rowB)
			cases["second page cut"] = []listingReply{{200, pageA}, {200, pageB[:len(pageB)-1]}}
			cases["second page refused"] = []listingReply{{200, pageA}, {500, ""}}
		}

		for name, replies := range cases {
			t.Run(p.name+"/"+name, func(t *testing.T) {
				m, err := refreshAgainst(t, p, []string{first, second}, replies)
				if err == nil {
					t.Error("the refresh reported success on an incomplete listing")
				}
				// io.EOF means an empty body, which some callers accept.
				if strings.Contains(name, "cut") && errors.Is(err, io.EOF) {
					t.Errorf("a cut listing reads as an empty body: %v", err)
				}
				for _, hash := range []string{first, second} {
					entry, getErr := m.storage.Get(hash)
					if getErr != nil || entry.Providers[p.name] == nil {
						t.Errorf("entry %s lost its placement: %v", hash[:4], getErr)
					}
				}
			})
		}

		// The same setup does remove a placement when a whole listing lacks it.
		t.Run(p.name+"/whole and empty", func(t *testing.T) {
			m, err := refreshAgainst(t, p, []string{first, second}, []listingReply{{200, empty}})
			if err != nil {
				t.Fatalf("refresh error = %v", err)
			}
			for _, hash := range []string{first, second} {
				if _, err := m.storage.Get(hash); err == nil {
					t.Errorf("entry %s is still there, so this test cannot see a removal", hash[:4])
				}
			}
		})
	}
}

// refreshAgainst stores one entry per hash and refreshes from a provider that
// gives the replies in order, repeating the last one.
func refreshAgainst(t *testing.T, p listingProvider, hashes []string, replies []listingReply) (*Manager, error) {
	t.Helper()
	m := newProviderLifecycleManager(t)
	m.queue = newQueue(m.storage, "")
	for i, hash := range hashes {
		persistLifecycleEntry(t, m, lifecycleEntry(hash, p.name, fmt.Sprint(i+1)))
	}
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reply := replies[min(int(calls.Add(1)), len(replies))-1]
		w.WriteHeader(reply.status)
		_, _ = io.WriteString(w, reply.body)
	}))
	t.Cleanup(server.Close)

	client := p.connect(t, config.Debrid{Name: p.name, Provider: p.name, APIKey: "key", DownloadAPIKeys: []string{"key"}}, server.URL)
	return m, m.doRefreshTorrents(context.Background(), p.name, client)
}
