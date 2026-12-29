package realdebrid

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/common/rar"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"go.uber.org/ratelimit"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
)

const (
	profileCacheDuration = 1 * time.Hour
	// profileRetryInterval is how long an expired profile keeps being served
	// after a refresh failed.
	profileRetryInterval = 1 * time.Minute

	// torrentsPageSize is how many rows one /torrents request asks for.
	torrentsPageSize = 1000

	// statusPollInterval is the gap between two /torrents/info polls while a
	// freshly submitted magnet is still being accepted. Unchanged from the
	// original loop — only the number of times it may repeat is now bounded.
	statusPollInterval = 2 * time.Second

	// defaultStatusPollCeiling is the fallback used when debrid_status_timeout is
	// empty (an upgraded config, or a client built directly in a test). It
	// matches the "60s" seeded by config.setDefaults.
	defaultStatusPollCeiling = 60 * time.Second
)

type RealDebrid struct {
	Host string `json:"host"`

	APIKey                string
	accountsManager       *account.Manager
	client                *request.Client
	repairClient          *request.Client
	autoExpiresLinksAfter time.Duration
	logger                zerolog.Logger

	rarSemaphore chan struct{}
	profile      profileCache
	config       config.Debrid
	retries      int
}

// profileCache holds the last account profile RealDebrid gave us.
type profileCache struct {
	mu        sync.Mutex // held while fetching, so callers share one request
	value     *types.Profile
	expiresAt time.Time
}

// New builds a client for one RealDebrid account. clientOptions apply to the
// main and the repair client, after the defaults.
func New(dc config.Debrid, ratelimits map[string]ratelimit.Limiter, clientOptions ...request.ClientOption) (*RealDebrid, error) {
	headers := map[string]string{
		"Authorization": fmt.Sprintf("Bearer %s", dc.APIKey),
	}
	if dc.UserAgent != "" {
		headers["User-Agent"] = dc.UserAgent
	}
	_log := logger.New(dc.Name)

	autoExpiresLinksAfter, err := utils.ParseDuration(dc.AutoExpireLinksAfter)
	if autoExpiresLinksAfter == 0 || err != nil {
		autoExpiresLinksAfter = 48 * time.Hour
	}

	cfg := config.Get()

	accounts := account.NewManager(dc, ratelimits["download"], _log)
	throttle := accounts.Throttle(dc.APIKey)

	opts := []request.ClientOption{
		request.WithHeaders(headers),
		request.WithMaxRetries(cfg.Retries),
		request.WithRateLimiter(ratelimits["main"]),
		request.WithThrottle(throttle),
		// 🛑 429 IS NOT RETRIED HERE, AND RETRYING IT WAS THE STORM'S ENGINE.
		//
		// This listed 429 as the ONLY retryable status, so RealDebrid's answer
		// to "you are asking too fast" was met with up to cfg.Retries more
		// requests, spaced by a backoff capped at 30s each. add_pacer.go has
		// carried the reason that is wrong since it was written:
		//
		//	RealDebrid 250 requests/minute, GLOBAL across every endpoint.
		//	⚠️ Refused requests COUNT TOWARD THE LIMIT. Retrying into a 429
		//	therefore makes the situation strictly worse — which is exactly how
		//	the measured storm sustained itself.
		//
		// The code did the opposite of its own research. Measured on the live
		// account with decypharr out of the path, RealDebrid answers an add
		// refusal in ~0.15s — while the median time from add attempt to
		// recorded verdict inside decypharr was 205s. Nearly all of that was
		// this backoff: a worker held for minutes re-asking a question already
		// answered, spending the budget that decides the next answer.
		//
		// It also made us miss the openings. RealDebrid grants add capacity in
		// short bursts, and a worker asleep in a 30s backoff sleeps through them.
		//
		// An EMPTY list, not the default set — the default includes 429 as well.
		// Network failures and 5xx still retry; retryablehttp's own policy covers
		// those and is untouched. A 429 now returns immediately as
		// RateLimitedError, the classifier holds the entry, and the add pacer
		// slows the LANE, which is the layer that can pace without holding a
		// worker hostage.
		request.WithRetryableStatus(),
		request.WithProxy(dc.Proxy),
	}

	repairOpts := []request.ClientOption{
		request.WithHeaders(headers),
		request.WithLogger(_log),
		request.WithMaxRetries(4),
		request.WithRetryableStatus(429),
		request.WithRateLimiter(ratelimits["repair"]),
		request.WithThrottle(throttle),
		request.WithProxy(dc.Proxy),
	}

	r := &RealDebrid{
		Host:                  "https://api.real-debrid.com/rest/1.0",
		APIKey:                dc.APIKey,
		accountsManager:       accounts,
		autoExpiresLinksAfter: autoExpiresLinksAfter,
		client:                request.New(append(opts, clientOptions...)...),
		repairClient:          request.New(append(repairOpts, clientOptions...)...),
		logger:                logger.New(dc.Name),
		rarSemaphore:          make(chan struct{}, 2),
		config:                dc,
		retries:               cfg.Retries,
	}

	go func() {
		if _, err := r.GetProfile(); err != nil {
			r.logger.Error().Err(err).Msg("Failed to get RealDebrid profile")
		}
	}()
	return r, nil
}

func (r *RealDebrid) Logger() zerolog.Logger {
	return r.logger
}

// doGet performs a GET request using the main client
func (r *RealDebrid) doGet(endpoint string, result any) (*http.Response, error) {
	u, err := url.Parse(r.Host + endpoint)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if result != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.ContentLength != 0 {
		if err := request.DecodeJSON(resp, result); err != nil {
			return resp, err
		}
	}

	return resp, nil
}

// doPost performs a POST request with form data
func (r *RealDebrid) doPostForm(endpoint string, formData map[string]string, result any) (*http.Response, error) {
	form := url.Values{}
	for k, v := range formData {
		form.Set(k, v)
	}

	req, err := http.NewRequest(http.MethodPost, r.Host+endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if result != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.ContentLength != 0 {
		if err := request.DecodeJSON(resp, result); err != nil {
			return resp, err
		}
	}

	return resp, nil
}

// doPut performs a PUT request with body
func (r *RealDebrid) doPut(endpoint string, body []byte, contentType string, result any) (*http.Response, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}

	req, err := http.NewRequest(http.MethodPut, r.Host+endpoint, bodyReader)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if result != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.ContentLength != 0 {
		if err := request.DecodeJSON(resp, result); err != nil {
			return resp, err
		}
	}

	return resp, nil
}

// doGetWithClient performs a GET using a specific client
func (r *RealDebrid) doGetWithClient(ctx context.Context, client *request.Client, fullURL string, queryParams map[string]string, result any) (*http.Response, error) {
	u, err := url.Parse(fullURL)
	if err != nil {
		return nil, err
	}

	if queryParams != nil {
		q := u.Query()
		for k, v := range queryParams {
			q.Set(k, v)
		}
		u.RawQuery = q.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if result != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 && resp.ContentLength != 0 {
		if err := request.DecodeJSON(resp, result); err != nil {
			return resp, err
		}
	}

	return resp, nil
}

// doPostFormWithClient performs a POST with form data using a specific client
func (r *RealDebrid) doPostFormWithClient(ctx context.Context, client *request.Client, fullURL string, formData map[string]string, result any, errorResult any) (*http.Response, error) {
	form := url.Values{}
	for k, v := range formData {
		form.Set(k, v)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fullURL, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if result != nil && resp.ContentLength != 0 {
			if err := request.DecodeJSON(resp, result); err != nil {
				return resp, err
			}
		}
	} else {
		if errorResult != nil && resp.ContentLength != 0 {
			if err := request.DecodeJSON(resp, errorResult); err != nil {
				return resp, err
			}
		}
	}

	return resp, nil
}

// getSelectedFiles maps RealDebrid's links onto the selected files.
//
// 🔴 AN ABSENT FILE HERE MUST NEVER LOOK LIKE "THE PROVIDER HAS NO SUCH FILE".
//
// Two shapes used to drop selected files without a word:
//
//   - more selected files than links returned an EMPTY map, silently, so a
//     torrent RealDebrid holds and serves read as having no files at all;
//   - several selected files packed into ONE archive link (RealDebrid does
//     this) became a single synthetic "<name>.rar", so an entry exposing the
//     real filenames matched nothing.
//
// Both made live content unservable, and repair then deleted it while the
// provider still held it (production specimen: torrent O6BBRWR7GWAP2, an .avi
// and a .fra.ac3, both selected, one link). Every such case now sets
// t.MappingMismatch and t.UnmappedFiles and logs a WARN, so a caller can tell
// "our mapping failed" from "the provider dropped it".
func (r *RealDebrid) getSelectedFiles(t *types.Torrent, data torrentInfo) (map[string]types.File, error) {
	files := make(map[string]types.File)
	selectedFiles := make([]types.File, 0)
	t.MappingMismatch = ""
	t.UnmappedFiles = nil

	for _, f := range data.Files {
		if f.Selected == 1 {
			selectedFiles = append(selectedFiles, types.File{
				TorrentId: t.Id,
				Name:      filepath.Base(f.Path),
				Path:      filepath.Base(f.Path),
				Size:      f.Bytes,
				Id:        strconv.Itoa(f.ID),
			})
		}
	}

	if len(selectedFiles) == 0 {
		return files, nil
	}

	// Handle RARed torrents (single link, multiple files)
	if len(data.Links) == 1 && len(selectedFiles) > 1 {
		return r.handleRarArchive(t, data, selectedFiles)
	}

	if len(selectedFiles) > len(data.Links) {
		// Links only exist once RealDebrid has the content, so a torrent still
		// downloading legitimately has fewer (usually zero). Only a downloaded
		// torrent with missing links is a mismatch.
		if data.Status == "downloaded" {
			r.recordMappingMismatch(t, data, types.MappingMismatchSelectedExceedsLinks, selectedFiles)
		}
		return files, nil
	}

	// POSITIONAL. /torrents/info carries no per-link file identifier, and
	// validating each link up front would cost one /unrestrict call per file
	// per sync. RealDebrid emits one link per selected file in file order, and
	// fetchDownloadLink checks the unrestricted filename and size against the
	// file at mint time, which catches a mis-assignment before any byte of the
	// wrong file is served.
	if len(data.Links) > len(selectedFiles) {
		r.logger.Warn().
			Str("infohash", data.Hash).
			Str("torrent_id", t.Id).
			Int("selected", len(selectedFiles)).
			Int("links", len(data.Links)).
			Msg("RealDebrid returned more links than selected files; positional mapping may be misaligned")
	}
	for i, f := range selectedFiles {
		f.Link = data.Links[i]
		files[f.Name] = f
	}

	return files, nil
}

// recordMappingMismatch marks t as held-but-unmapped and logs it. unmapped are
// the selected files that got no individual mapping.
func (r *RealDebrid) recordMappingMismatch(t *types.Torrent, data torrentInfo, reason string, unmapped []types.File) {
	names := make([]string, 0, len(unmapped))
	for _, f := range unmapped {
		names = append(names, f.Name)
	}
	t.MappingMismatch = reason
	t.UnmappedFiles = names

	selected := 0
	for _, f := range data.Files {
		if f.Selected == 1 {
			selected++
		}
	}
	r.logger.Warn().
		Str("infohash", data.Hash).
		Str("torrent_id", t.Id).
		Str("name", t.Name).
		Str("reason", reason).
		Int("selected", selected).
		Int("links", len(data.Links)).
		Strs("unmapped_files", names).
		Msg("RealDebrid holds this torrent but its links do not map onto the selected files")
}

func (r *RealDebrid) handleRarFallback(t *types.Torrent, data torrentInfo) map[string]types.File {
	files := make(map[string]types.File)
	file := types.File{
		TorrentId: t.Id,
		Id:        "0",
		Name:      t.Name + ".rar",
		Size:      data.Bytes,
		IsRar:     true,
		ByteRange: nil,
		Path:      t.Name + ".rar",
		Link:      data.Links[0],
		Generated: time.Now(),
	}
	files[file.Name] = file
	return files
}

// rarNameReplacer mirrors RealDebrid's substitution of special characters with
// '_' in the paths it writes into its archives.
var rarNameReplacer = strings.NewReplacer("|", "_", "\"", "_", "\\", "_", "?", "_", "*", "_", ":", "_", "<", "_", ">", "_")

// handleRarArchive maps a torrent whose selected files RealDebrid packed into a
// single archive link.
//
// 🔴 THE WHOLE-ARCHIVE "<name>.rar" IS ALWAYS PRESENT, AND INNER FILES ARE ONLY
// EVER ADDED NEXT TO IT.
//
// The placement's file set is REPLACED on every provider refresh while the
// entry's file set is only merged into, and repair scores an entry file the
// placement lacks as broken. This used to return EITHER the synthetic .rar OR
// the unpacked files, so switching between the two (turning unpack_rar on, a
// header read failing once, an unpack that newly succeeds) dropped a name from
// the placement. That stranded it in the entry, still listed in the mount,
// unreadable, scored broken, and fatal to any symlink pointing at it. With the
// archive always present and inner files strictly additive, no name a
// placement has ever exposed for this torrent can leave it.
//
// Inner files are mapped only when unpack_rar is on AND the reader can prove
// the entry's bytes are its content: stored, unencrypted, not split across
// volumes (rar.File.Streamable). Every selected file that is not mapped is
// reported via t.MappingMismatch / t.UnmappedFiles.
func (r *RealDebrid) handleRarArchive(t *types.Torrent, data torrentInfo, selectedFiles []types.File) (map[string]types.File, error) {
	files := r.handleRarFallback(t, data)

	mapped := 0
	if r.config.UnpackRar {
		mapped = r.mapRarInnerFiles(t, data, selectedFiles, files)
	}

	if mapped < len(selectedFiles) {
		unmapped := make([]types.File, 0, len(selectedFiles)-mapped)
		for _, f := range selectedFiles {
			if m, ok := files[f.Name]; !ok || m.ByteRange == nil {
				unmapped = append(unmapped, f)
			}
		}
		r.recordMappingMismatch(t, data, types.MappingMismatchPackedArchive, unmapped)
	}
	return files, nil
}

// mapRarInnerFiles reads the archive's headers and adds each selected file whose
// entry is streamable to files, as a byte range inside the single link. It
// returns how many selected files it mapped. Any failure leaves files as it was.
func (r *RealDebrid) mapRarInnerFiles(t *types.Torrent, data torrentInfo, selectedFiles []types.File, files map[string]types.File) int {
	// This will block if 2 RAR operations are already in progress
	r.rarSemaphore <- struct{}{}
	defer func() {
		<-r.rarSemaphore
	}()

	log := r.logger.With().Str("infohash", data.Hash).Str("torrent_id", t.Id).Str("name", t.Name).Logger()

	linkFile := &types.File{TorrentId: t.Id, Link: data.Links[0]}
	downloadLinkObj, err := r.GetDownloadLink(context.Background(), t.Id, linkFile)
	if err != nil {
		log.Warn().Err(err).Msg("Packed archive: could not mint its download link; inner files left unmapped")
		return 0
	}

	reader, err := rar.NewReader(downloadLinkObj.DownloadLink)
	if err != nil {
		log.Warn().Err(err).Msg("Packed archive: could not open it as RAR4; inner files left unmapped")
		return 0
	}

	rarFiles, err := reader.GetFiles()
	if err != nil {
		log.Warn().Err(err).Msg("Packed archive: could not read its headers; inner files left unmapped")
		return 0
	}

	selectedByName := make(map[string]*types.File, len(selectedFiles))
	for i := range selectedFiles {
		selectedByName[rarNameReplacer.Replace(selectedFiles[i].Name)] = &selectedFiles[i]
	}

	now := time.Now()
	mapped := 0
	for _, rarFile := range rarFiles {
		selected, exists := selectedByName[rarFile.Name()]
		if !exists {
			if !rarFile.IsDirectory {
				log.Warn().Str("archive_entry", rarFile.Path).Msg("Packed archive entry matches no selected file")
			}
			continue
		}
		if err := rarFile.Streamable(); err != nil {
			log.Warn().Err(err).Str("file", selected.Name).
				Msg("Packed archive entry cannot be served from the archive bytes; left unmapped")
			continue
		}
		if _, taken := files[selected.Name]; taken {
			// Only the synthetic archive name can be here already. Never
			// replace it: a name already exposed must keep resolving.
			log.Warn().Str("file", selected.Name).Msg("Packed archive entry collides with the archive name; left unmapped")
			continue
		}
		file := *selected
		file.IsRar = true
		file.ByteRange = rarFile.ByteRange()
		file.Link = data.Links[0]
		file.Generated = now
		files[file.Name] = file
		mapped++
	}
	log.Info().Int("mapped", mapped).Int("selected", len(selectedFiles)).Msg("Packed archive unpacked")
	return mapped
}

func (r *RealDebrid) getTorrentFiles(t *types.Torrent, data torrentInfo) map[string]types.File {
	files := make(map[string]types.File)
	cfg := config.Get()
	idx := 0

	for _, f := range data.Files {
		name := filepath.Base(f.Path)
		if err := cfg.IsFileAllowed(name, f.Bytes); err != nil {
			continue
		}

		file := types.File{
			TorrentId: t.Id,
			Name:      name,
			Path:      name,
			Size:      f.Bytes,
			Id:        strconv.Itoa(f.ID),
		}
		files[name] = file
		idx++
	}
	return files
}

// IsAvailable is DEAD AT THE PROVIDER and must not be called.
//
// /torrents/instantAvailability was disabled by Real-Debrid. Probed against
// three known-cached hashes on 2026-08-01, single and multi-hash forms, all
// four calls identical:
//
//	HTTP 403  {"error":"disabled_endpoint","error_code":37}
//
// The loop below is retained rather than deleted so the endpoint and the
// failure mode stay on the record, and because the errors are swallowed per
// batch — a caller would receive a silently empty map, i.e. "nothing is
// cached", which is a fabricated answer rather than an error. See the contract
// note on common.Client.IsAvailable before considering any use of this.
func (r *RealDebrid) IsAvailable(hashes []string) map[string]bool {
	result := make(map[string]bool)

	for i := 0; i < len(hashes); i += 200 {
		end := min(i+200, len(hashes))

		validHashes := make([]string, 0, end-i)
		for _, hash := range hashes[i:end] {
			if hash != "" {
				validHashes = append(validHashes, hash)
			}
		}

		if len(validHashes) == 0 {
			continue
		}

		hashStr := strings.Join(validHashes, "/")
		var data AvailabilityResponse

		resp, err := r.doGet(fmt.Sprintf("/torrents/instantAvailability/%s", hashStr), &data)
		if err != nil {
			r.logger.Error().Err(err).Msg("Error checking availability")
			continue
		}

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			for _, h := range hashes[i:end] {
				hosters, exists := data[strings.ToLower(h)]
				if exists && len(hosters.Rd) > 0 {
					result[h] = true
				}
			}
		}
	}
	return result
}

func (r *RealDebrid) SubmitMagnet(t *types.Torrent) (*types.Torrent, error) {
	if t.Magnet.IsTorrent() {
		return r.addTorrent(t)
	}
	return r.addMagnet(t)
}

func (r *RealDebrid) addTorrent(t *types.Torrent) (*types.Torrent, error) {
	var data AddMagnetSchema

	resp, err := r.doPut("/torrents/addTorrent", t.Magnet.File, "application/x-bittorrent", &data)
	if err != nil {
		return nil, addFailure(nil, err)
	}

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		switch resp.StatusCode {
		case 509:
			return nil, addFailure(resp, customerror.TooManyActiveDownloadsError)
		case http.StatusTooManyRequests:
			// Belt and braces. The shared client retries 429 and types the
			// give-up itself, so this branch is only reachable when retries are
			// disabled or the policy changes — but an untyped 429 here would be
			// answered with a 400 to the *arr, and that failure mode is too
			// expensive to leave depending on a setting in another package.
			return nil, addFailure(resp, customerror.RateLimitedError)
		}
		return nil, addFailure(resp, fmt.Errorf("unexpected status code: %d", resp.StatusCode))
	}

	t.Id = data.Id
	t.Debrid = r.config.Name
	t.Added = time.Now()

	return t, nil
}

// addFailure marks err as customerror.NewAddNotCreated when RealDebrid refused
// the add or never got it. A repeated attempt stays unmarked: the first one may
// have created the transfer before its answer was lost.
func addFailure(resp *http.Response, err error) error {
	if resp == nil {
		if request.NotSent(err) {
			return customerror.NewAddNotCreated(err)
		}
		return err
	}
	refused := resp.StatusCode == 509 ||
		(resp.StatusCode >= 400 && resp.StatusCode < 500 && resp.StatusCode != http.StatusRequestTimeout)
	if refused && !request.Retried(resp) {
		return customerror.NewAddNotCreated(err)
	}
	return err
}

func (r *RealDebrid) addMagnet(t *types.Torrent) (*types.Torrent, error) {
	var data AddMagnetSchema

	formData := map[string]string{"magnet": t.Magnet.Link}
	resp, err := r.doPostForm("/torrents/addMagnet", formData, &data)
	if err != nil {
		return nil, addFailure(nil, err)
	}

	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated:
		t.Id = data.Id
		t.Debrid = r.config.Name
		t.Added = time.Now()
		return t, nil

	case 509:
		return nil, addFailure(resp, customerror.TooManyActiveDownloadsError)

	case http.StatusTooManyRequests:
		// See addTorrent: the shared client normally types this before it gets
		// here, and an untyped 429 costs the grab.
		return nil, addFailure(resp, customerror.RateLimitedError)

	default:
		return nil, addFailure(resp, fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode))
	}
}

func (r *RealDebrid) GetTorrent(torrentId string) (*types.Torrent, error) {
	var data torrentInfo

	resp, err := r.doGet(fmt.Sprintf("/torrents/info/%s", torrentId), &data)
	if err != nil {
		return nil, err
	}

	switch resp.StatusCode {
	case http.StatusOK:
		addedOn := data.Added
		if addedOn.IsZero() {
			addedOn = time.Now()
		}
		t := &types.Torrent{
			Id:               data.ID,
			Name:             data.Filename,
			Bytes:            data.Bytes,
			Progress:         data.Progress,
			Speed:            data.Speed,
			Seeders:          data.Seeders,
			Added:            addedOn,
			Status:           types.TorrentStatus(data.Status),
			Filename:         data.Filename,
			OriginalFilename: data.OriginalFilename,
			Links:            data.Links,
			Debrid:           r.config.Name,
		}

		t.Files = r.getTorrentFiles(t, data)
		return t, nil
	case http.StatusNotFound:
		return nil, customerror.TorrentNotFoundError

	default:
		return nil, fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode)
	}
}

func (r *RealDebrid) GetDownloadingStatus() []string {
	return []string{"downloading", "magnet_conversion", "queued", "compressing", "uploading"}
}

// isDeadRealDebridStatus reports whether a RealDebrid status string is a
// TERMINAL failure — the torrent will never become servable where it stands.
//
// An explicit ALLOWLIST, deliberately, and not `getStatus(s) ==
// TorrentStatusError`. getStatus reaches its error case through a catch-all
// `default`, so every status RealDebrid has not documented — and every one it
// adds in future — reads as an error there. That is harmless for "is this
// usable yet" and unacceptable here, because this verdict feeds destructive
// components. An unrecognised status must fall through as NOT dead and be
// resolved by the ordinary payload probe, which moves real bytes.
//
// Documented RealDebrid statuses NOT listed here, for the record:
// magnet_conversion, waiting_files_selection, queued, downloading, downloaded,
// compressing, uploading.
func isDeadRealDebridStatus(status string) bool {
	switch status {
	case "magnet_error", "error", "virus", "dead":
		return true
	default:
		return false
	}
}

func getStatus(status string) types.TorrentStatus {
	switch status {
	case "downloading", "magnet_conversion", "queued", "compressing", "uploading", "waiting_files_selection":
		return types.TorrentStatusDownloading
	case "downloaded":
		return types.TorrentStatusDownloaded
	default:
		return types.TorrentStatusError
	}
}

// UpdateTorrent re-reads one torrent. The library sync calls it in bulk, so it
// yields to every other request.
func (r *RealDebrid) UpdateTorrent(t *types.Torrent) error {
	return r.updateTorrent(request.WithPriority(context.Background(), utils.PriorityLow), t)
}

func (r *RealDebrid) updateTorrent(ctx context.Context, t *types.Torrent) error {
	var data torrentInfo

	resp, err := r.doGetWithClient(ctx, r.client, fmt.Sprintf("%s/torrents/info/%s", r.Host, t.Id), nil, &data)
	if err != nil {
		return err
	}

	switch resp.StatusCode {
	case http.StatusOK:
		t.Name = data.Filename
		t.Bytes = data.Bytes
		t.Progress = data.Progress
		t.Status = types.TorrentStatus(data.Status)
		t.Speed = data.Speed
		t.Seeders = data.Seeders
		t.Status = getStatus(data.Status)
		t.Filename = data.Filename
		t.OriginalFilename = data.OriginalFilename
		t.Links = data.Links
		t.Debrid = r.config.Name
		t.Files, _ = r.getSelectedFiles(t, data)

		return nil

	case http.StatusNotFound:
		return customerror.TorrentNotFoundError

	default:
		return fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode)
	}
}

// statusPollCeiling resolves how long CheckStatus may keep re-polling, read
// LIVE per call so the knob applies without restarting the mount — this is a
// knob an operator reaches for mid-incident. A parse error falls back to the
// default and is logged, because a typo silently restoring an unbounded poll is
// the exact failure the ceiling exists to prevent.
func (r *RealDebrid) statusPollCeiling() time.Duration {
	raw := ""
	if cfg := config.Get(); cfg != nil {
		raw = cfg.DebridStatusTimeout
	}
	ceiling, err := utils.ParseReadCeiling(raw, defaultStatusPollCeiling)
	if err != nil {
		r.logger.Warn().Err(err).Str("debrid_status_timeout", raw).
			Msg("Invalid debrid_status_timeout; using default")
		return defaultStatusPollCeiling
	}
	return ceiling
}

// CheckStatus polls RealDebrid until a freshly submitted magnet reaches a state
// the caller can act on.
//
// THE POLL IS BOUNDED. Only one branch below re-polls at all:
// "waiting_files_selection", where decypharr posts the file selection and then
// asks again for the provider to act on it. Every other branch returns on its
// first pass. That loop used to have no context, no deadline and no iteration
// cap, so an account stuck in waiting_files_selection held its caller forever —
// and callers of this function include the re-insertion path, which until this
// release ran under Manager.copyEntryMu and so wedged every WebDAV
// DELETE/COPY/MOVE in the process along with it.
//
// A DEADLINE RATHER THAN A CONTEXT, deliberately. doGet/doPostForm build their
// requests with http.NewRequest and carry no context, so a context here would
// compile and bound nothing (the same reasoning as webdav.awaitBounded). A wall
// clock check between passes is the mechanism that actually stops the loop.
//
// ON EXPIRY THE ERROR IS TRANSIENT, NEVER A VERDICT.
// customerror.NewBackendTimeoutError is a retryable 503 that
// IsContentPermanentlyGone rejects, so a provider that will not answer can never
// be laundered into "this content is bad". The partially-populated torrent is
// still returned so the caller can compensate the placement it just created.
//
// A ceiling of <= 0 ("0"/"off"/"none") restores the historical unbounded loop
// verbatim, matching every other read-ceiling knob's "off" semantics so the
// escape hatch is real.
func (r *RealDebrid) CheckStatus(t *types.Torrent) (*types.Torrent, error) {
	ceiling := r.statusPollCeiling()
	var deadline time.Time
	if ceiling > 0 {
		deadline = time.Now().Add(ceiling)
	}
	polls := 0
	for {
		time.Sleep(statusPollInterval)
		polls++

		var data torrentInfo

		resp, err := r.doGet(fmt.Sprintf("/torrents/info/%s", t.Id), &data)
		if err != nil {
			r.logger.Info().Msgf("ERROR Checking file: %v", err)
			return t, err
		}

		if resp.StatusCode == http.StatusNotFound {
			return t, customerror.TorrentNotFoundError
		}
		if resp.StatusCode != http.StatusOK {
			return t, fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode)
		}

		debridStatus := data.Status
		t.Name = data.Filename
		t.Filename = data.Filename
		t.OriginalFilename = data.OriginalFilename
		t.Bytes = data.Bytes
		t.Progress = data.Progress

		t.Speed = data.Speed
		t.Seeders = data.Seeders
		t.Links = data.Links
		t.Status = getStatus(debridStatus)
		t.Debrid = r.config.Name
		t.Added = data.Added
		if data.Hash != "" {
			t.InfoHash = data.Hash
		}
		if debridStatus == "waiting_files_selection" {
			t.Status = types.TorrentStatusDownloading
			t.Files = r.getTorrentFiles(t, data)
			if len(t.Files) == 0 {
				return t, fmt.Errorf("no valid files found: %w", customerror.TorrentFailedError)
			}
			filesId := make([]string, 0)
			for _, f := range t.Files {
				filesId = append(filesId, f.Id)
			}

			selectURL := fmt.Sprintf("/torrents/selectFiles/%s", t.Id)
			selectResp, err := r.doPostForm(selectURL, map[string]string{"files": strings.Join(filesId, ",")}, nil)
			if err != nil {
				return t, err
			}

			if selectResp.StatusCode != http.StatusNoContent {
				if selectResp.StatusCode == 509 {
					return nil, customerror.TooManyActiveDownloadsError
				}
				return t, fmt.Errorf("realdebrid API error: Status: %d", selectResp.StatusCode)
			}
			// The ceiling is checked HERE, after a full pass, so every call is
			// guaranteed at least one real attempt no matter how small the knob is
			// set. Only this branch can loop, so this is the only place it belongs.
			if !deadline.IsZero() && !time.Now().Before(deadline) {
				r.logger.Warn().
					Str("torrent_id", t.Id).
					Dur("ceiling", ceiling).
					Int("polls", polls).
					Msg("Provider stayed in waiting_files_selection past its ceiling; giving up as transient")
				return t, customerror.NewBackendTimeoutError(fmt.Errorf(
					"realdebrid torrent %s stayed in waiting_files_selection for %s (%d polls)",
					t.Id, ceiling, polls,
				))
			}
			continue
		} else if debridStatus == "downloaded" {
			t.Status = types.TorrentStatusDownloaded
			t.Files, err = r.getSelectedFiles(t, data)
			if err != nil {
				return t, err
			}

			r.logger.Info().Msgf("Torrent: %s downloaded to RD", t.Name)
			return t, nil
		} else if t.Status == types.TorrentStatusDownloading {
			if !t.DownloadUncached {
				err := fmt.Errorf("torrent: %s: %w", t.Name, customerror.TorrentNotCachedError)
				// Only "downloading" says RealDebrid lacks the content. The other
				// in-progress states are a magnet still being resolved, a queue, or
				// content it already has and is packing.
				if debridStatus == "downloading" {
					err = customerror.NewProviderRefusal(err)
				}
				return t, err
			}
			return t, nil
		} else {
			r.logger.Warn().
				Str("torrent_id", t.Id).
				Str("debrid_status", debridStatus).
				Str("mapped_status", string(t.Status)).
				Msg("Unexpected debrid status, treating as error")
			err := fmt.Errorf("torrent: %s has error status: %s: %w", t.Name, debridStatus, customerror.TorrentFailedError)
			switch debridStatus {
			case "magnet_error", "virus", "dead":
				// "error" is not here: it names a fault, not the content.
				err = customerror.NewProviderRefusal(err)
			}
			return t, err
		}
	}
}

func (r *RealDebrid) DeleteTorrent(torrentId string) error {
	// A delete frees a slot and ends the polling of this torrent. Waiting behind
	// that polling would keep both alive.
	ctx := request.WithPriority(context.Background(), utils.PriorityHigh)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, r.Host+fmt.Sprintf("/torrents/delete/%s", torrentId), nil)
	if err != nil {
		return err
	}

	resp, err := r.client.Do(req)
	if err != nil {
		// Transport failure: the request never got a verdict, so it is safe and
		// correct to retry.
		return customerror.NewError(fmt.Errorf("realdebrid delete %s: %w", torrentId, err), http.StatusServiceUnavailable, "", false, false).Retryable()
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		r.logger.Info().Msgf("Torrent: %s deleted from RD", torrentId)
		return nil
	case resp.StatusCode == http.StatusNotFound:
		// ALREADY GONE IS A SATISFIED DELETE, not a failure. The caller's whole
		// reason for deleting is to release the provider slot, and a torrent
		// RealDebrid does not have is not holding one. Reporting an error here
		// would strand the entry: its slot is free, but the caller would refuse
		// to fail it on the grounds that the slot is still held.
		r.logger.Debug().Msgf("Torrent: %s already absent from RD; delete satisfied", torrentId)
		return nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
		// Rate limiting and server-side faults are transient by definition.
		// These used to be indistinguishable from a 403, because every non-2xx
		// collapsed into one untyped "API error: Status: %d" string — so a
		// caller could not tell "try again shortly" from "this will never work".
		return customerror.NewError(fmt.Errorf("realdebrid delete %s: status %d", torrentId, resp.StatusCode), resp.StatusCode, "", false, false).Retryable()
	default:
		// 401/403/4xx: retrying cannot change the outcome.
		return customerror.NewPermanentError(fmt.Errorf("realdebrid delete %s: status %d", torrentId, resp.StatusCode))
	}
}

func (r *RealDebrid) GetFileDownloadLinks(t *types.Torrent) (map[string]types.DownloadLink, error) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error

	files := make(map[string]types.File)
	links := make(map[string]types.DownloadLink)

	_files := t.GetFiles()
	wg.Add(len(_files))

	for _, f := range _files {
		go func(file types.File) {
			defer wg.Done()
			link, err := r.GetDownloadLink(context.Background(), t.Id, &file)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			if link.Empty() {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("realdebrid API error: download link not found for file %s", file.Name)
				}
				mu.Unlock()
				return
			}

			file.DownloadLink = link
			mu.Lock()
			files[file.Name] = file
			links[file.Name] = link
			mu.Unlock()
		}(f)
	}

	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}

	t.Files = files
	return links, nil
}

// CheckFile probes link availability with a two-way verdict: nil (available) or
// types.ErrAvailabilityIndeterminate (unknown). Anything that is not a clean 2xx
// must NOT score healthy — an outage or a rate limit is not evidence that the
// file is fine.
//
// 🔴 A 404/410 HERE IS NOT A CONTENT VERDICT, AND TREATING IT AS ONE DELETED
// LIVE CONTENT.
//
// This used to return HosterUnavailableError for 404/410 and call it
// "definitively gone". Two things were wrong with that, and production paid for
// both:
//
//  1. `/unrestrict/check` IS A FIXED API ROUTE. A 404 on it describes OUR
//     request or their infrastructure, not the resource. AllDebrid's CheckFile
//     already says exactly this about its own endpoint, in as many words — this
//     function made the mistake that comment warns against.
//
//  2. THE SENTINEL MEANS THE OPPOSITE EVERYWHERE ELSE. HosterUnavailableError
//     is the canonical TRANSIENT class: reinsertReason treats it as a
//     re-insertion trigger, Fixer wraps its inconclusive result in it precisely
//     to say "no verdict was reached", and IsContentPermanentlyGone excludes it
//     by name. The repair probe nonetheless recorded it as broken, which is
//     destructive-eligible — so one sentinel carried two opposite meanings
//     depending on which function produced it.
//
// Measured: a sweep logged "Re-insertion inconclusive: no provider reached a
// verdict about the content; entry left unmarked" and PRUNE deleted the entry
// ONE SECOND LATER. Both audited survivors unlock 200 OK on RealDebrid today,
// and one was re-grabbed and fully re-downloaded afterwards. The premise for
// deleting them was this branch.
//
// Genuine death has its own signals, measured across 21 probes: HTTP 451
// (`infringing_file`, code 35), a torrent that resolves with `links: 0`, and
// absence from the account listing. A 404 from this endpoint was not observed
// once. Death is detected by those, not by this.
func (r *RealDebrid) CheckFile(ctx context.Context, infohash, link string) error {
	form := url.Values{}
	form.Set("link", link)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.Host+"/unrestrict/check", strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("%w: realdebrid check: building request: %w", types.ErrAvailabilityIndeterminate, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := r.repairClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: realdebrid check: transport error: %w", types.ErrAvailabilityIndeterminate, err)
	}
	defer resp.Body.Close()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	default:
		return fmt.Errorf("%w: realdebrid check: HTTP status %d", types.ErrAvailabilityIndeterminate, resp.StatusCode)
	}
}

func (r *RealDebrid) fetchDownloadLink(ctx context.Context, account *account.Account, id string, file *types.File) (types.DownloadLink, error) {
	emptyLink := types.DownloadLink{}
	link := file.Link
	// A reader is waiting for this link.
	ctx = request.WithPriority(ctx, utils.PriorityHigh)
	if link == "" {
		// RealDebrid answers an empty link with HTTP 400, code 1 (missing
		// parameter). A file recorded while its torrent was still downloading
		// has no link yet, so read the current one instead.
		var err error
		if link, err = r.currentLink(ctx, id, file.Name); err != nil {
			return emptyLink, err
		}
	}
	if strings.HasPrefix(link, "https://real-debrid.com/d/") && len(link) > 39 {
		link = link[0:39]
	}

	formData := map[string]string{"link": link}
	var errResp ErrorResponse
	var data UnrestrictResponse

	resp, err := r.doPostFormWithClient(ctx, account.Client(), fmt.Sprintf("%s/unrestrict/link/", r.Host), formData, &data, &errResp)
	if err != nil {
		return emptyLink, err
	}
	if resp.StatusCode != http.StatusOK {
		// 🔴 404/410 FROM THE MINT IS A DEFINITIVE ANSWER, AND IT USED TO LEAVE
		// AS AN UNTYPED STRING.
		//
		// This is the API saying it cannot resolve the resource at all — not a
		// hoster having a bad day, not a rate limit. The SERVE path has no doubt
		// about it: the same file answers `500 failed to get download link: 404`
		// to a reader. The repair probe reached the identical 404 and reported
		// `unknown`, because it arrived as a bare fmt.Errorf that no typed test
		// could match, so verifyPayload fell to its indeterminate default.
		//
		// Measured: 3,017 entries in `unknown` against 64 `broken` in one sweep —
		// 6.4% of everything probed. Unknown is non-actionable, so none of them
		// were ever pruned, the arr symlinks never dangled, nothing reaped them,
		// and Plex opened files that read zero bytes.
		//
		// Third time this exact class has bitten: the cool-off wrapper flattening
		// its error to text, the Content-Range check whose verdict nothing read,
		// and now a definitive status that never became a type. The rule that
		// keeps earning itself: a classification is worth what the weakest link
		// between the answer and the test is worth.
		//
		// NOT the CDN 404. resolveHTTPStreamResponse deliberately does not treat a
		// 404 on the download URL as dead, because debrid CDNs also 404 for merely
		// expired links that a re-mint fixes. This is the mint itself failing,
		// which is the case that re-minting cannot fix.
		if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
			return emptyLink, customerror.NewContentGoneError(
				fmt.Errorf("realdebrid: unrestrict returned HTTP %d for %s (code %d)", resp.StatusCode, file.Name, errResp.ErrorCode),
			)
		}
		switch errResp.ErrorCode {
		// 19 (hoster temporarily unavailable) and 24 (file unavailable) are the
		// hoster having a bad day. They clear on their own, they say nothing
		// about whether the content still exists, and no number of failed
		// re-insertion cycles during an outage may turn them into a durable
		// verdict — see Fixer.FixTorrent and link.Service.handleBadLink, which
		// both refuse to condemn on anything that is not a content verdict.
		case 19, 24:
			return emptyLink, customerror.HosterUnavailableError
		// 35 is `infringing_file`, served as HTTP 451: the release has been taken
		// down for legal reasons and is never coming back on this provider.
		//
		// IT USED TO SHARE THE LINE ABOVE. Sharing it meant a takedown and an
		// outage were the same value to every caller, so a takedown could only
		// ever be discovered the way an outage was — by exhausting re-insertion
		// and condemning the entry — and once condemned it stayed listed and
		// re-refused reads forever, because nothing downstream could tell the
		// two apart. Splitting the case is what lets one become permanent and
		// the other stay harmless.
		case 35:
			return emptyLink, customerror.NewContentTakedownError(
				fmt.Errorf("realdebrid: infringing_file (code 35) for %s", file.Name),
			)
		case 23, 34, 36:
			return emptyLink, customerror.TrafficExceededError
		default:
			return emptyLink, fmt.Errorf("realdebrid API error: Status: %d || Code: %d", resp.StatusCode, errResp.ErrorCode)
		}
	}
	if data.Download == "" {
		return emptyLink, fmt.Errorf("realdebrid API error: download link not found")
	}
	if err := r.checkMintedFile(id, file, data); err != nil {
		return emptyLink, err
	}
	now := time.Now()
	dl := types.DownloadLink{
		Debrid:       r.config.Name,
		Token:        account.Token,
		Filename:     data.Filename,
		Size:         data.Filesize,
		Link:         data.Link,
		DownloadLink: data.Download,
		Generated:    now,
		ExpiresAt:    now.Add(r.autoExpiresLinksAfter),
	}
	return dl, nil
}

// currentLink reads the link of one file from the torrent itself.
func (r *RealDebrid) currentLink(ctx context.Context, torrentID, filename string) (string, error) {
	if torrentID == "" {
		return "", fmt.Errorf("realdebrid: no link recorded for %q", filename)
	}
	torrent := &types.Torrent{Id: torrentID}
	if err := r.updateTorrent(ctx, torrent); err != nil {
		return "", fmt.Errorf("realdebrid: read the link of %q from torrent %s: %w", filename, torrentID, err)
	}
	link := torrent.Files[filename].Link
	if link == "" {
		return "", fmt.Errorf("realdebrid: torrent %s (%s) has no link for %q", torrentID, torrent.Status, filename)
	}
	return link, nil
}

// checkMintedFile validates the positional link-to-file mapping at the one
// moment RealDebrid tells us what a link really is: unrestricting it returns
// the file's name and size, at no extra API cost.
//
// A link that resolves to a file with BOTH a different size and a different
// name is a mis-assignment, and serving it would hand a player the wrong file.
// It returns types.ErrProviderFileMappingMismatch, which says nothing about the
// content. A single difference only logs: RealDebrid rewrites some characters
// in names, and a size alone is too weak to refuse a read on.
//
// Skipped where the link is legitimately not the file: an inner file of a
// packed archive (ByteRange set), the whole-archive alias (.rar), and callers
// that did not say what they expect (no name or no size).
func (r *RealDebrid) checkMintedFile(torrentID string, file *types.File, data UnrestrictResponse) error {
	if file == nil || file.ByteRange != nil || file.Name == "" || file.Size <= 0 || data.Filesize <= 0 {
		return nil
	}
	if strings.EqualFold(filepath.Ext(file.Name), ".rar") {
		return nil
	}
	sizeMatches := data.Filesize == file.Size
	nameMatches := data.Filename == "" || strings.EqualFold(
		rarNameReplacer.Replace(filepath.Base(data.Filename)),
		rarNameReplacer.Replace(filepath.Base(file.Name)),
	)
	if sizeMatches && nameMatches {
		return nil
	}
	event := r.logger.Warn()
	if !sizeMatches && !nameMatches {
		event = r.logger.Error()
	}
	event.
		Str("torrent_id", torrentID).
		Str("file", file.Name).
		Int64("file_size", file.Size).
		Str("link_filename", data.Filename).
		Int64("link_filesize", data.Filesize).
		Bool("size_matches", sizeMatches).
		Bool("name_matches", nameMatches).
		Msg("RealDebrid link resolves to a different file than mapped")
	if !sizeMatches && !nameMatches {
		return fmt.Errorf("%w: realdebrid torrent %s: link for %q (%d bytes) resolves to %q (%d bytes)",
			types.ErrProviderFileMappingMismatch, torrentID, file.Name, file.Size, data.Filename, data.Filesize)
	}
	return nil
}

func (r *RealDebrid) GetDownloadLink(ctx context.Context, id string, file *types.File) (types.DownloadLink, error) {
	return r.accountsManager.GetDownloadLink(ctx, id, file, r.fetchDownloadLink)
}

// getTorrents fetches one page. downloadedOnly applies the `usable` filter that
// GetTorrents' contract promises; GetAllTorrents passes false so failed and
// in-flight torrents survive. The first return value is the number of rows the
// API returned BEFORE filtering — see the comment at the return.
func (r *RealDebrid) getTorrents(offset int, limit int, downloadedOnly bool) (int, []*types.Torrent, error) {
	torrents := make([]*types.Torrent, 0)

	queryParams := make(map[string]string)
	if offset > 0 {
		queryParams["offset"] = fmt.Sprintf("%d", offset)
	}
	if limit > 0 {
		queryParams["limit"] = fmt.Sprintf("%d", limit)
	}

	// Need to get headers, so we create request manually
	u, err := url.Parse(r.Host + "/torrents")
	if err != nil {
		return 0, torrents, err
	}
	q := u.Query()
	for k, v := range queryParams {
		q.Set(k, v)
	}
	u.RawQuery = q.Encode()

	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return 0, torrents, err
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return 0, torrents, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return 0, torrents, nil
	}

	if resp.StatusCode != http.StatusOK {
		return 0, torrents, fmt.Errorf("realdebrid API error: %d", resp.StatusCode)
	}

	var data []TorrentsResponse
	if err := request.DecodeJSON(resp, &data); err != nil {
		return 0, torrents, err
	}

	for _, row := range data {
		if downloadedOnly && row.Status != "downloaded" {
			continue
		}
		// The /torrents LIST endpoint carries no per-file data at all
		// (TorrentsResponse has no Files field) — only /torrents/info/{id}
		// does. Files stays empty here on purpose. This used to end with a
		// `for _, f := range t.Files` loop that read the freshly-made empty map
		// on the NEW torrent rather than any API data, so it looked like file
		// population and was a no-op.
		torrents = append(torrents, &types.Torrent{
			Id:               row.Id,
			Name:             row.Filename,
			Bytes:            row.Bytes,
			Progress:         row.Progress,
			Speed:            row.Speed,
			Seeders:          row.Seeders,
			Status:           getStatus(row.Status),
			ProviderStatus:   row.Status,
			ProviderDead:     isDeadRealDebridStatus(row.Status),
			Filename:         row.Filename,
			OriginalFilename: row.Filename,
			Links:            row.Links,
			Files:            make(map[string]types.File),
			InfoHash:         row.Hash,
			Debrid:           r.config.Name,
			Added:            row.Added,
		})
	}
	// The FETCHED row count, not the kept count: it is what the caller must
	// advance its offset by. Returning the filtered count made the pager
	// re-request rows it had already skipped and, worse, treat a page that
	// happened to contain no `downloaded` rows as the end of the list.
	return len(data), torrents, nil
}

// GetAllTorrents lists every torrent RealDebrid holds, across all statuses.
//
// It used to delegate straight to GetTorrents, and the doc comment claimed that
// was equivalent because "/torrents paginates every status". The pagination
// does — but GetTorrents then dropped every row whose status was not
// `downloaded` before returning, so GetAllTorrents could not observe a single
// error, magnet_error, dead or virus entry. It answered "nothing is broken" for
// any RealDebrid account, with total confidence. That is the precise failure the
// GetAllTorrents contract warns about, so the filter is now a parameter rather
// than an assumption.
func (r *RealDebrid) GetAllTorrents() ([]*types.Torrent, error) {
	return r.listTorrents(false)
}

// GetTorrents lists torrents RealDebrid considers usable, i.e. `downloaded`.
func (r *RealDebrid) GetTorrents() ([]*types.Torrent, error) {
	return r.listTorrents(true)
}

func (r *RealDebrid) listTorrents(downloadedOnly bool) ([]*types.Torrent, error) {
	limit := torrentsPageSize
	if r.config.Limit != 0 {
		limit = r.config.Limit
	}
	hardLimit := r.config.Limit

	allTorrents := make([]*types.Torrent, 0)
	offset := 0
	for {
		fetched, torrents, err := r.getTorrents(offset, limit, downloadedOnly)
		if err != nil {
			// Return the error, never the partial list. A truncated
			// enumeration that reads as complete is exactly what lets a caller
			// infer "absent, therefore fine".
			return nil, err
		}
		if fetched == 0 {
			break
		}
		allTorrents = append(allTorrents, torrents...)
		// Advance by rows FETCHED, not rows kept — see getTorrents.
		offset += fetched
		if hardLimit != 0 && len(allTorrents) >= hardLimit {
			break
		}
	}

	return allTorrents, nil
}

// ListStatuses reads the state of the given torrents from the listing. It pages
// until it has seen every id or the listing ends.
//
// config.Limit is not applied: it cuts a listing short, which is fine for a
// library view and wrong here.
func (r *RealDebrid) ListStatuses(ids []string) (map[string]*types.Torrent, error) {
	missing := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		missing[id] = struct{}{}
	}
	found := make(map[string]*types.Torrent, len(ids))
	for offset := 0; len(missing) > 0; {
		fetched, torrents, err := r.getTorrents(offset, torrentsPageSize, false)
		if err != nil {
			return nil, err
		}
		if fetched == 0 {
			break
		}
		for _, torrent := range torrents {
			if _, wanted := missing[torrent.Id]; wanted {
				found[torrent.Id] = torrent
				delete(missing, torrent.Id)
			}
		}
		offset += fetched
	}
	return found, nil
}

func (r *RealDebrid) RefreshDownloadLinks() error {
	return r.accountsManager.RefreshLinks(r.fetchDownloadLinks)
}

func (r *RealDebrid) fetchDownloadLinks(acc *account.Account) ([]types.DownloadLink, error) {
	links := make([]types.DownloadLink, 0)
	limit := 1000
	offset := 0
	for {
		batchLinks, err := r._getDownloadLinks(acc, offset, limit)
		if err != nil {
			return nil, err
		}
		if len(batchLinks) == 0 {
			break
		}
		links = append(links, batchLinks...)
		offset += len(batchLinks)
	}
	return links, nil
}

func (r *RealDebrid) _getDownloadLinks(acc *account.Account, offset int, limit int) ([]types.DownloadLink, error) {
	var data []DownloadsResponse

	queryParams := map[string]string{
		"limit": fmt.Sprintf("%d", limit),
	}
	if offset > 0 {
		queryParams["offset"] = fmt.Sprintf("%d", offset)
	}

	resp, err := r.doGetWithClient(context.Background(), acc.Client(), fmt.Sprintf("%s/downloads", r.Host), queryParams, &data)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode)
	}
	links := make([]types.DownloadLink, 0)
	for _, d := range data {
		links = append(links, types.DownloadLink{
			Debrid:       r.config.Name,
			Token:        acc.Token,
			Filename:     d.Filename,
			Size:         d.Filesize,
			Link:         d.Link,
			DownloadLink: d.Download,
			Generated:    d.Generated,
			ExpiresAt:    d.Generated.Add(r.autoExpiresLinksAfter),
			Id:           d.Id,
		})
	}
	return links, nil
}

func (r *RealDebrid) Config() config.Debrid {
	return r.config
}

func (r *RealDebrid) getClientProfile(client *request.Client) (*types.Profile, error) {
	var data profileResponse

	// One small request an hour, which must not wait behind a queue of polls.
	ctx := request.WithPriority(context.Background(), utils.PriorityHigh)
	resp, err := r.doGetWithClient(ctx, client, fmt.Sprintf("%s/user", r.Host), nil, &data)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode)
	}

	profile := &types.Profile{
		Name:       r.config.Name,
		Id:         data.Id,
		Username:   data.Username,
		Email:      data.Email,
		Points:     data.Points,
		Premium:    data.Premium,
		Expiration: data.Expiration,
		Type:       data.Type,
	}
	return profile, nil
}

// GetProfile returns the account profile, asking RealDebrid at most once an hour.
// When a refresh fails it returns the previous profile: a busy request budget
// says nothing about the account.
func (r *RealDebrid) GetProfile() (*types.Profile, error) {
	r.profile.mu.Lock()
	defer r.profile.mu.Unlock()

	if r.profile.value != nil && time.Now().Before(r.profile.expiresAt) {
		return r.profile.value, nil
	}
	profile, err := r.getClientProfile(r.client)
	if err != nil {
		if r.profile.value == nil {
			return nil, err
		}
		r.logger.Debug().Err(err).Msg("Could not refresh the RealDebrid profile; keeping the previous one")
		r.profile.expiresAt = time.Now().Add(profileRetryInterval)
		return r.profile.value, nil
	}
	r.profile.value = profile
	r.profile.expiresAt = time.Now().Add(profileCacheDuration)
	return profile, nil
}

func (r *RealDebrid) GetAvailableSlots() (int, error) {
	var data AvailableSlotsResponse

	resp, err := r.doGet("/torrents/activeCount", &data)
	if err != nil {
		return 0, err
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("realdebrid API error: Status: %d", resp.StatusCode)
	}

	// minimum_free_slot holds back capacity for other consumers of this
	// account. Defaults to 0, so it is inert unless deliberately set.
	//
	// Its ORIGINAL purpose (upstream #83: "Minimum number of active pots to
	// maintain (used for cached stuffs, etc.)") was headroom for privileged add
	// paths while a ticker-driven drainer filled the account — that asymmetry
	// is gone, since every add now passes one admission check. The surviving
	// purpose is different and still real: an account decypharr does not own
	// exclusively.
	//
	// It is not a race guard. If this reading loses a race with the provider's
	// own accounting, the provider refuses and the job requeues, which is
	// already correct without any reserve.
	return data.TotalSlots - data.ActiveSlots - r.config.MinimumFreeSlot, nil
}

func (r *RealDebrid) AccountManager() *account.Manager {
	return r.accountsManager
}

func (r *RealDebrid) SyncAccounts() {
	r.accountsManager.Sync(r.syncAccount)
}

func (r *RealDebrid) syncAccount(acc *account.Account) error {
	if acc.Token == "" {
		return fmt.Errorf("account %s has no token", acc.Username)
	}
	profile, err := r.getClientProfile(acc.Client())
	if err != nil {
		return fmt.Errorf("error syncing account %s: %w", acc.Username, err)
	}
	acc.Username = profile.Username
	acc.Expiration = profile.Expiration

	var trafficData TrafficResponse
	trafficResp, err := r.doGetWithClient(context.Background(), acc.Client(), fmt.Sprintf("%s/traffic/details", r.Host), nil, &trafficData)
	if err != nil {
		return nil
	}
	if trafficResp.StatusCode != http.StatusOK {
		return nil
	}

	if len(trafficData) == 0 {
		acc.TrafficUsed.Store(0)
	} else {
		today := time.Now().Format(time.DateOnly)
		if todayData, exists := trafficData[today]; exists {
			acc.TrafficUsed.Store(todayData.Bytes)
		}
	}
	return nil
}

func (r *RealDebrid) deleteDownloadLink(account *account.Account, downloadLink types.DownloadLink) error {
	req, err := http.NewRequest(http.MethodDelete, fmt.Sprintf("%s/downloads/delete/%s", r.Host, downloadLink.Id), nil)
	if err != nil {
		return err
	}

	if _, err = account.Client().Do(req); err != nil {
		return err
	}
	return nil
}

func (r *RealDebrid) DeleteLink(downloadLink types.DownloadLink) error {
	return r.accountsManager.DeleteDownloadLink(downloadLink, r.deleteDownloadLink)
}

// SpeedTest measures API latency and download speed using cached links
func (r *RealDebrid) SpeedTest(ctx context.Context) types.SpeedTestResult {
	result := types.SpeedTestResult{
		Provider: r.config.Name,
		TestedAt: time.Now(),
	}

	// Measure latency by hitting the user endpoint
	start := time.Now()
	resp, err := r.doGet("/user", nil)
	latency := time.Since(start)

	if err != nil {
		result.Error = fmt.Sprintf("latency test failed: %v", err)
		return result
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		result.Error = fmt.Sprintf("latency test unexpected status: %d", resp.StatusCode)
		return result
	}
	result.LatencyMs = latency.Milliseconds()

	// Try to measure download speed using a cached link
	current := r.accountsManager.Current()
	if current == nil {
		return result // Latency only, no cached links
	}

	link, found := current.GetRandomLink()
	if !found || link.DownloadLink == "" {
		return result // Latency only, no cached links
	}

	// Download first 1MB to measure speed
	const downloadSize = 1 * 1024 * 1024 // 1MB
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.DownloadLink, nil)
	if err != nil {
		return result // Return latency, skip speed test
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", downloadSize-1))

	downloadStart := time.Now()
	dlResp, err := current.Client().Do(req)
	if err != nil {
		return result // Return latency, skip speed test
	}
	defer dlResp.Body.Close()

	// Read all content
	data, err := io.ReadAll(dlResp.Body)
	downloadDuration := time.Since(downloadStart)

	if err != nil || len(data) == 0 {
		return result // Return latency, skip speed test
	}

	result.BytesRead = int64(len(data))
	if downloadDuration.Seconds() > 0 {
		result.SpeedMBps = float64(result.BytesRead) / downloadDuration.Seconds() / (1024 * 1024)
	}

	return result
}

func (r *RealDebrid) SupportsCheck() bool {
	return true
}
