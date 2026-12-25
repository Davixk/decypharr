package alldebrid

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	json "github.com/bytedance/sonic"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"go.uber.org/ratelimit"
)

const (
	allDebridAPIHost                  = "https://api.alldebrid.com"
	allDebridMagnetUploadEndpoint     = "/v4.1/magnet/upload"
	allDebridMagnetUploadFileEndpoint = "/v4.1/magnet/upload/file"
	allDebridMagnetStatusEndpoint     = "/v4.1/magnet/status"
	allDebridMagnetDeleteEndpoint     = "/v4.1/magnet/delete"
	allDebridLinkUnlockEndpoint       = "/v4.1/link/unlock"
	allDebridLinkInfosEndpoint        = "/v4.1/link/infos"
	allDebridUserEndpoint             = "/v4.1/user"
	allDebridUserLinksDeleteEndpoint  = "/v4.1/user/links/delete"
)

type AllDebrid struct {
	Host                  string `json:"host"`
	APIKey                string
	accountsManager       *account.Manager
	autoExpiresLinksAfter time.Duration
	client                *request.Client
	repairClient          *request.Client
	Profile               *types.Profile `json:"profile"`
	logger                zerolog.Logger
	config                config.Debrid
	linkWaits             []time.Duration // delays between link checks, defaultLinkWaits when nil
}

func New(dc config.Debrid, ratelimits map[string]ratelimit.Limiter) (*AllDebrid, error) {
	cfg := config.Get()
	headers := map[string]string{
		"Authorization": fmt.Sprintf("Bearer %s", dc.APIKey),
	}
	if dc.UserAgent != "" {
		headers["User-Agent"] = dc.UserAgent
	}
	_log := logger.New(dc.Name)

	accounts := account.NewManager(dc, ratelimits["download"], _log)
	throttle := accounts.Throttle(dc.APIKey)

	opts := []request.ClientOption{
		request.WithHeaders(headers),
		request.WithRateLimiter(ratelimits["main"]),
		request.WithThrottle(throttle),
		request.WithMaxRetries(cfg.Retries),
		// AllDebrid documents 503 as its other rate-limit answer, next to 429.
		request.WithRetryableStatus(http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable),
	}
	if dc.Proxy != "" {
		opts = append(opts, request.WithProxy(dc.Proxy))
	}
	repairOpts := []request.ClientOption{
		request.WithHeaders(headers),
		request.WithRateLimiter(ratelimits["repair"]),
		request.WithThrottle(throttle),
		request.WithMaxRetries(4),
		request.WithRetryableStatus(http.StatusTooManyRequests, http.StatusServiceUnavailable),
	}
	if dc.Proxy != "" {
		repairOpts = append(repairOpts, request.WithProxy(dc.Proxy))
	}

	autoExpiresLinksAfter, err := utils.ParseDuration(dc.AutoExpireLinksAfter)
	if autoExpiresLinksAfter == 0 || err != nil {
		autoExpiresLinksAfter = 48 * time.Hour
	}
	ad := &AllDebrid{
		Host:                  allDebridAPIHost,
		APIKey:                dc.APIKey,
		accountsManager:       accounts,
		autoExpiresLinksAfter: autoExpiresLinksAfter,
		client:                request.New(opts...),
		repairClient:          request.New(repairOpts...),
		logger:                _log,
		config:                dc,
	}
	return ad, nil
}

func (ad *AllDebrid) Config() config.Debrid {
	return ad.config
}

func (ad *AllDebrid) Logger() zerolog.Logger {
	return ad.logger
}

// AllDebrid limit codes. AllDebrid has no endpoint that reports remaining
// capacity, so its errors ARE the capacity signal — a limit that is enforced
// must be reported when exceeded, and this is where it arrives.
//
// The two below are NOT the same condition and must not be handled alike:
//
//	MAGNET_TOO_MANY_ACTIVE  documented: "Already have maximum allowed active
//	                        magnets (30)". Concurrency. Clears as our own
//	                        magnets finish, so a short retry is correct.
//	MAGNET_TOO_MANY         UNDOCUMENTED — absent from AllDebrid's published
//	                        error list. Observed in production as "Magnets
//	                        limit reached (1000 accross all tabs)" (their
//	                        typo), firing while ZERO magnets were active.
//	                        Whatever it counts, it is not concurrency, and
//	                        finishing work does not release it.
//
// Because MAGNET_TOO_MANY is undocumented, its exact meaning (daily add budget
// vs lifetime storage cap) is unverified. The mapping below deliberately does
// not depend on knowing: both readings agree it is not freed by our own
// completions, which is the only property the retry cadence needs.
const (
	adErrMagnetTooManyActive = "MAGNET_TOO_MANY_ACTIVE"
	adErrMagnetTooMany       = "MAGNET_TOO_MANY"

	// adErrMagnetInvalidID answers a request about a magnet id AllDebrid no
	// longer has.
	adErrMagnetInvalidID = "MAGNET_INVALID_ID"
)

func newAllDebridAPIError(apiErr *errorResponse) error {
	if apiErr == nil {
		return fmt.Errorf("alldebrid API error: provider returned an error")
	}

	// Classify before formatting, so every endpoint that funnels through
	// decodeAllDebridResponse gets typed limit errors rather than a string the
	// caller has to re-parse. The original text is preserved by wrapping.
	if typed := allDebridLimitError(apiErr); typed != nil {
		return typed
	}
	if apiErr.Code == adErrMagnetInvalidID {
		return fmt.Errorf("%w: alldebrid %s: %s", customerror.TorrentNotFoundError, apiErr.Code, apiErr.Message)
	}

	switch {
	case apiErr.Code != "" && apiErr.Message != "":
		return fmt.Errorf("alldebrid API error: %s: %s", apiErr.Code, apiErr.Message)
	case apiErr.Code != "":
		return fmt.Errorf("alldebrid API error: %s", apiErr.Code)
	case apiErr.Message != "":
		return fmt.Errorf("alldebrid API error: %s", apiErr.Message)
	default:
		return fmt.Errorf("alldebrid API error: provider returned an error")
	}
}

// allDebridLimitError maps AllDebrid's capacity codes onto the shared admission
// errors, or returns nil when the code is not a capacity condition.
func allDebridLimitError(apiErr *errorResponse) error {
	switch apiErr.Code {
	case adErrMagnetTooManyActive:
		return fmt.Errorf("%w: alldebrid %s: %s", customerror.TooManyActiveDownloadsError, apiErr.Code, apiErr.Message)
	case adErrMagnetTooMany:
		return fmt.Errorf("%w: alldebrid %s: %s", customerror.ProviderAddQuotaExhaustedError, apiErr.Code, apiErr.Message)
	default:
		return nil
	}
}

func decodeAllDebridResponse(resp *http.Response, result any) error {
	if resp == nil {
		return fmt.Errorf("alldebrid API error: empty HTTP response")
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("alldebrid API error: reading response: %w", err)
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 {
		if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
			return fmt.Errorf("alldebrid API error: HTTP status %d", resp.StatusCode)
		}
		// AllDebrid may answer some calls (e.g. deletes) with an empty body.
		// That is only acceptable when the caller does not expect data.
		if result == nil || resp.StatusCode == http.StatusNoContent {
			return nil
		}
		return fmt.Errorf("alldebrid API error: HTTP status %d: empty response", resp.StatusCode)
	}

	var envelope apiResponse
	if err := json.Unmarshal(body, &envelope); err != nil {
		return fmt.Errorf("alldebrid API error: HTTP status %d: decoding response: %w", resp.StatusCode, err)
	}
	if envelope.Status == "error" || envelope.Error != nil {
		return newAllDebridAPIError(envelope.Error)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("alldebrid API error: HTTP status %d", resp.StatusCode)
	}
	if envelope.Status != "success" {
		return fmt.Errorf("alldebrid API error: unexpected response status %q", envelope.Status)
	}
	if result != nil {
		if err := json.Unmarshal(body, result); err != nil {
			return fmt.Errorf("alldebrid API error: decoding response data: %w", err)
		}
	}
	return nil
}

func (ad *AllDebrid) doAccountRequest(ctx context.Context, account *account.Account, endpoint string, queryParams map[string]string, result any) (*http.Response, error) {
	u, err := url.Parse(ad.Host + endpoint)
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

	resp, err := account.Client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := decodeAllDebridResponse(resp, result); err != nil {
		return resp, err
	}

	return resp, nil
}

// doRequest performs a GET request and unmarshals the response
func (ad *AllDebrid) doRequest(endpoint string, queryParams map[string]string, result any) (*http.Response, error) {
	u, err := url.Parse(ad.Host + endpoint)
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

	req, err := http.NewRequest(http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}

	resp, err := ad.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := decodeAllDebridResponse(resp, result); err != nil {
		return resp, err
	}

	return resp, nil
}

// IsAvailable always returns an empty map: AllDebrid exposes no endpoint for
// testing whether an infohash is already cached.
//
// ⚠️ An empty map means "no information", NOT "nothing is cached" — but a
// caller doing `if !avail[hash]` cannot tell those apart and will conclude
// every release is uncached. Do not wire this into an admission or gating
// decision. See the contract note on common.Client.IsAvailable.
func (ad *AllDebrid) IsAvailable(hashes []string) map[string]bool {
	return make(map[string]bool)
}

func (ad *AllDebrid) doPostFile(endpoint string, fileData []byte, result any) (*http.Response, error) {
	u, err := url.Parse(ad.Host + endpoint)
	if err != nil {
		return nil, err
	}

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("files[]", "torrent.torrent")
	if err != nil {
		return nil, err
	}
	if _, err = part.Write(fileData); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}

	req, err := http.NewRequest(http.MethodPost, u.String(), &body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())

	resp, err := ad.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if err := decodeAllDebridResponse(resp, result); err != nil {
		return resp, err
	}
	return resp, nil
}

func (ad *AllDebrid) SubmitMagnet(torrent *types.Torrent) (*types.Torrent, error) {
	if torrent.Magnet.IsTorrent() {
		return ad.addTorrentFile(torrent)
	}
	return ad.addMagnetLink(torrent)
}

func (ad *AllDebrid) addTorrentFile(torrent *types.Torrent) (*types.Torrent, error) {
	var data UploadFileResponse

	_, err := ad.doPostFile(allDebridMagnetUploadFileEndpoint, torrent.Magnet.File, &data)
	if err != nil {
		return nil, err
	}

	files := data.Data.Files
	if len(files) == 0 {
		return nil, fmt.Errorf("error adding torrent file: no files returned")
	}
	f := files[0]
	if f.Error != nil {
		return nil, fmt.Errorf("alldebrid file upload: %w", newAllDebridAPIError(f.Error))
	}
	if f.ID == 0 {
		return nil, fmt.Errorf("alldebrid file upload: no magnet ID returned")
	}
	torrent.Id = strconv.Itoa(f.ID)
	torrent.Added = time.Now()
	return torrent, nil
}

func (ad *AllDebrid) addMagnetLink(torrent *types.Torrent) (*types.Torrent, error) {
	var data UploadMagnetResponse

	_, err := ad.doRequest(allDebridMagnetUploadEndpoint, map[string]string{"magnets[]": torrent.Magnet.Link}, &data)
	if err != nil {
		return nil, err
	}

	magnets := data.Data.Magnets
	if len(magnets) == 0 {
		return nil, fmt.Errorf("error adding torrent. No magnets returned")
	}
	magnet := magnets[0]
	// AllDebrid refuses a single magnet inside an HTTP 200 "success" envelope.
	// Without this check the refusal was recorded as an accepted add with ID 0.
	if magnet.Error != nil {
		return nil, fmt.Errorf("alldebrid magnet upload: %w", newAllDebridAPIError(magnet.Error))
	}
	if magnet.ID == 0 {
		return nil, fmt.Errorf("alldebrid magnet upload: no magnet ID returned")
	}
	torrent.Id = strconv.Itoa(magnet.ID)
	torrent.Added = time.Now()
	return torrent, nil
}

func getAlldebridStatus(statusCode int) types.TorrentStatus {
	switch {
	case statusCode == 4:
		return types.TorrentStatusDownloaded
	case statusCode >= 0 && statusCode <= 3:
		return types.TorrentStatusDownloading
	default:
		return types.TorrentStatusError
	}
}

// alldebridFirstErrorStatusCode is the bottom of AllDebrid's terminal-failure
// band. Its documented ladder is 0-3 in progress, 4 Ready, and 5+ failures:
//
//	5 Upload fail · 6 Internal error on unpacking · 7 Not downloaded in 20 min
//	8 File too big · 9 Internal error · 10 Download took more than 72h
//	11 Deleted on the hoster website
const alldebridFirstErrorStatusCode = 5

// isDeadAlldebridStatus reports whether an AllDebrid statusCode is a TERMINAL
// failure.
//
// Bounded from BELOW on purpose, which is the whole difference from
// getAlldebridStatus above: that one's `default` arm also captures NEGATIVE and
// otherwise-nonsensical codes, so a malformed or absent statusCode would read as
// a failure. Here an out-of-band code must fall through as NOT dead — this
// verdict feeds destructive components, and the payload probe is the correct
// resolver for anything unrecognised.
//
// The band is used rather than an exact code list because the live API returns
// human labels outside the documented set ("Expired - Files removed", "No peer
// after 30 minutes" were both observed on this account); those carry codes in
// the failure band even though their wording is undocumented. The label travels
// separately as ProviderStatus so the verdict names AllDebrid's own words.
func isDeadAlldebridStatus(statusCode int) bool {
	return statusCode >= alldebridFirstErrorStatusCode
}

func (ad *AllDebrid) flattenFiles(torrentId string, files []MagnetFile, parentPath string, index *int) map[string]types.File {
	result := make(map[string]types.File)

	cfg := config.Get()

	for _, f := range files {
		currentPath := f.Name
		if parentPath != "" {
			currentPath = filepath.Join(parentPath, f.Name)
		}

		if f.Elements != nil {
			subFiles := ad.flattenFiles(torrentId, f.Elements, currentPath, index)
			for k, v := range subFiles {
				if _, ok := result[k]; ok {
					result[v.Path] = v
				} else {
					result[k] = v
				}
			}
		} else {
			fileName := filepath.Base(f.Name)

			if err := cfg.IsFileAllowed(f.Name, f.Size); err != nil {
				continue
			}

			*index++
			file := types.File{
				TorrentId: torrentId,
				Id:        strconv.Itoa(*index),
				Name:      fileName,
				Size:      f.Size,
				Path:      currentPath,
				Link:      f.Link,
			}
			result[file.Name] = file
		}
	}

	return result
}

func magnetForID(res *MagnetStatusResponse, torrentID string) (magnetInfo, error) {
	if len(res.Data.Magnets) == 0 {
		return magnetInfo{}, fmt.Errorf(
			"%w: alldebrid magnet status for ID %q: expected exactly one magnet, got 0",
			customerror.TorrentNotFoundError,
			torrentID,
		)
	}
	if len(res.Data.Magnets) != 1 {
		return magnetInfo{}, fmt.Errorf(
			"alldebrid magnet status for ID %q: expected exactly one magnet, got %d",
			torrentID,
			len(res.Data.Magnets),
		)
	}

	requestedID, err := strconv.Atoi(torrentID)
	if err != nil {
		return magnetInfo{}, fmt.Errorf("alldebrid magnet status: invalid requested ID %q: %w", torrentID, err)
	}
	magnet := res.Data.Magnets[0]
	if magnet.Id != requestedID {
		return magnetInfo{}, fmt.Errorf(
			"alldebrid magnet status for ID %q returned magnet ID %d",
			torrentID,
			magnet.Id,
		)
	}
	return magnet, nil
}

// magnetAdded returns when AllDebrid completed the magnet, or when it was
// uploaded while it is unfinished. An unfinished magnet has completionDate 0,
// which as a Unix time is 1970: old enough for every age check to call it
// abandoned. With neither date the zero time says "unknown", which those checks
// already treat as no verdict.
func magnetAdded(magnet magnetInfo) time.Time {
	switch {
	case magnet.CompletionDate > 0:
		return time.Unix(magnet.CompletionDate, 0)
	case magnet.UploadDate > 0:
		return time.Unix(magnet.UploadDate, 0)
	default:
		return time.Time{}
	}
}

func (ad *AllDebrid) applyMagnetInfo(t *types.Torrent, data magnetInfo) {
	status := getAlldebridStatus(data.StatusCode)
	name := data.Filename
	if t.Files == nil {
		t.Files = make(map[string]types.File)
	}
	t.Id = strconv.Itoa(data.Id)
	t.Name = name
	t.Status = status
	t.Filename = name
	t.OriginalFilename = name
	t.Debrid = ad.config.Name
	t.Bytes = data.Size
	t.Seeders = data.Seeders
	if data.Hash != "" {
		t.InfoHash = data.Hash
	}
	t.Added = magnetAdded(data)
	if status == types.TorrentStatusDownloaded {
		t.Progress = 100
		index := -1
		t.Files = ad.flattenFiles(t.Id, data.Files, "", &index)
	} else {
		if data.Size > 0 {
			t.Progress = float64(data.Downloaded) / float64(data.Size) * 100
		}
		t.Speed = data.DownloadSpeed
	}
}

func (ad *AllDebrid) GetTorrent(torrentId string) (*types.Torrent, error) {
	var res MagnetStatusResponse

	_, err := ad.doRequest(allDebridMagnetStatusEndpoint, map[string]string{"id": torrentId}, &res)
	if err != nil {
		return nil, err
	}

	data, err := magnetForID(&res, torrentId)
	if err != nil {
		return nil, err
	}
	t := &types.Torrent{Files: make(map[string]types.File)}
	ad.applyMagnetInfo(t, data)
	return t, nil
}

func (ad *AllDebrid) UpdateTorrent(t *types.Torrent) error {
	_, err := ad.updateMagnet(t)
	return err
}

// updateMagnet refreshes t and returns the raw answer it was built from. The
// answer carries AllDebrid's own status code, which the normalized t.Status
// cannot express and refusedByAlldebrid needs.
func (ad *AllDebrid) updateMagnet(t *types.Torrent) (magnetInfo, error) {
	if t == nil {
		return magnetInfo{}, fmt.Errorf("alldebrid magnet status: cannot update a nil torrent")
	}
	var res MagnetStatusResponse

	_, err := ad.doRequest(allDebridMagnetStatusEndpoint, map[string]string{"id": t.Id}, &res)
	if err != nil {
		return magnetInfo{}, err
	}

	data, err := magnetForID(&res, t.Id)
	if err != nil {
		return magnetInfo{}, err
	}
	ad.applyMagnetInfo(t, data)
	return data, nil
}

// refusedByAlldebrid marks err when the status code says AllDebrid lacks the
// content or will not take it: 1 downloading, 7 no peers in 20 minutes, 8 too
// big, 10 over 72 hours. Queued (0), content it has and is moving (2, 3) and its
// own faults (5, 6, 9) say nothing definitive, and 11 is only about an old copy.
func refusedByAlldebrid(statusCode int, err error) error {
	switch statusCode {
	case 1, 7, 8, 10:
		return customerror.NewProviderRefusal(err)
	}
	return err
}

// defaultLinkWaits is how long CheckStatus waits for the links of a ready
// magnet. It stays short because an add can be waiting on the answer.
var defaultLinkWaits = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second}

// magnetLinksReady reports whether a ready magnet can be used: it lists at least
// one file, and every file we would serve has a link. A file the config filters
// out cannot hold the others back.
//
// Only for a per-ID answer. Rows of the list endpoint never carry files, so
// asking this about them would call the whole library unfinished.
func magnetLinksReady(files []MagnetFile) bool {
	cfg := config.Get()
	leaves := 0
	var ready func([]MagnetFile) bool
	ready = func(files []MagnetFile) bool {
		for _, f := range files {
			if f.Elements != nil {
				if !ready(f.Elements) {
					return false
				}
				continue
			}
			leaves++
			if f.Link == "" && cfg.IsFileAllowed(f.Name, f.Size) == nil {
				return false
			}
		}
		return true
	}
	return ready(files) && leaves > 0
}

func (ad *AllDebrid) CheckStatus(torrent *types.Torrent) (*types.Torrent, error) {
	waits := ad.linkWaits
	if waits == nil {
		waits = defaultLinkWaits
	}
	for attempt := 0; ; attempt++ {
		data, err := ad.updateMagnet(torrent)
		if err != nil || torrent == nil {
			return torrent, err
		}
		switch torrent.Status {
		case types.TorrentStatusDownloaded:
			// AllDebrid reports an uncached magnet ready shortly before it
			// publishes the file links. Accepting it then completes a download
			// that has no files.
			if !magnetLinksReady(data.Files) {
				if attempt < len(waits) {
					time.Sleep(waits[attempt])
					continue
				}
				torrent.Status = types.TorrentStatusDownloading
				// Transient on purpose: the caller keeps the magnet and asks again.
				return torrent, customerror.NewBackendTimeoutError(fmt.Errorf(
					"alldebrid magnet %s is ready but its file links are not published yet", torrent.Id))
			}
			ad.logger.Info().Msgf("Torrent: %s downloaded", torrent.Name)
			return torrent, nil
		case types.TorrentStatusDownloading:
			if !torrent.DownloadUncached {
				return torrent, refusedByAlldebrid(data.StatusCode, fmt.Errorf("torrent: %s: %w", torrent.Name, customerror.TorrentNotCachedError))
			}
			return torrent, nil
		case types.TorrentStatusError:
			return torrent, refusedByAlldebrid(data.StatusCode, fmt.Errorf("torrent: %s has error: %w", torrent.Name, customerror.TorrentFailedError))
		default:
			return torrent, refusedByAlldebrid(data.StatusCode, fmt.Errorf("torrent: %s has error: %w", torrent.Name, customerror.TorrentFailedError))
		}
	}
}

func (ad *AllDebrid) DeleteTorrent(torrentId string) error {
	_, err := ad.doRequest(allDebridMagnetDeleteEndpoint, map[string]string{"id": torrentId}, nil)
	if err != nil {
		return err
	}

	ad.logger.Info().Msgf("Torrent %s deleted from AD", torrentId)
	return nil
}

func (ad *AllDebrid) fetchDownloadLink(ctx context.Context, account *account.Account, id string, file *types.File) (types.DownloadLink, error) {
	var data DownloadLink

	_, err := ad.doAccountRequest(ctx, account, allDebridLinkUnlockEndpoint, map[string]string{"link": file.Link}, &data)
	if err != nil {
		return types.DownloadLink{}, err
	}
	link := data.Data.Link
	if link == "" {
		return types.DownloadLink{}, fmt.Errorf("download link is empty")
	}
	now := time.Now()
	dl := types.DownloadLink{
		Debrid:       ad.config.Name,
		Token:        ad.APIKey,
		Link:         file.Link,
		DownloadLink: link,
		Id:           data.Data.Id,
		Size:         file.Size,
		Filename:     file.Name,
		Generated:    now,
		ExpiresAt:    now.Add(ad.autoExpiresLinksAfter),
	}
	return dl, nil
}

func (ad *AllDebrid) GetDownloadLink(ctx context.Context, id string, file *types.File) (types.DownloadLink, error) {
	return ad.accountsManager.GetDownloadLink(ctx, id, file, ad.fetchDownloadLink)
}

// GetTorrents lists only magnets AllDebrid considers ready. Callers that need
// to see failed or in-flight magnets must use GetAllTorrents — the status
// filter below is exactly what hides them.
func (ad *AllDebrid) GetTorrents() ([]*types.Torrent, error) {
	return ad.listMagnets(map[string]string{"status": "ready"})
}

// GetAllTorrents drops the status filter, so failed and in-flight magnets are
// included. AllDebrid answers the unfiltered call in a single request — one
// request returned 4,997 entries in 0.8s on a live account, 153 of them broken
// (\"Expired - Files removed\", \"No peer after 30 minutes\").
func (ad *AllDebrid) GetAllTorrents() ([]*types.Torrent, error) {
	return ad.listMagnets(nil)
}

func (ad *AllDebrid) listMagnets(params map[string]string) ([]*types.Torrent, error) {
	torrents := make([]*types.Torrent, 0)
	var res MagnetStatusResponse

	_, err := ad.doRequest(allDebridMagnetStatusEndpoint, params, &res)
	if err != nil {
		return torrents, err
	}
	// Not an empty list: a reply without one says nothing about the account.
	if res.Data.Magnets == nil {
		return torrents, fmt.Errorf("alldebrid API error: the magnet listing has no magnets")
	}

	cfg := config.Get()

	for _, magnet := range res.Data.Magnets {
		t := &types.Torrent{
			Id:               strconv.Itoa(magnet.Id),
			Name:             magnet.Filename,
			Bytes:            magnet.Size,
			Status:           getAlldebridStatus(magnet.StatusCode),
			ProviderStatus:   magnet.Status,
			ProviderDead:     isDeadAlldebridStatus(magnet.StatusCode),
			Filename:         magnet.Filename,
			OriginalFilename: magnet.Filename,
			Files:            make(map[string]types.File),
			InfoHash:         magnet.Hash,
			Debrid:           ad.config.Name,
			Added:            magnetAdded(magnet),
		}
		for _, f := range magnet.Files {
			if err := cfg.IsFileAllowed(f.Name, f.Size); err != nil {
				continue
			}
			file := types.File{
				TorrentId: t.Id,
				Name:      f.Name,
				Size:      f.Size,
				Link:      f.Link,
			}
			t.Files[file.Name] = file
		}
		torrents = append(torrents, t)
	}

	return torrents, nil
}

func (ad *AllDebrid) fetchDownloadLinks(account *account.Account) ([]types.DownloadLink, error) {
	// AllDebrid does not support fetching all download links
	downloadLinks := make([]types.DownloadLink, 0)
	return downloadLinks, nil
}

func (ad *AllDebrid) RefreshDownloadLinks() error {
	return ad.accountsManager.RefreshLinks(ad.fetchDownloadLinks)
}

// CheckFile probes link availability with a three-way verdict:
// nil (available), customerror.HosterUnavailableError (definitively gone), or
// types.ErrAvailabilityIndeterminate (unknown).
//
// AllDebrid does not signal a dead link through the HTTP status of
// /link/infos — that endpoint is a fixed API route, so a 404/5xx there means
// our request or their infrastructure is wrong, not that the file is gone.
// Deadness is only ever reported by the per-link Error field inside a
// successfully decoded 200 envelope. Everything else (transport failure,
// non-success envelope such as AUTH_BAD_APIKEY, malformed body, unexpected
// info count) is indeterminate and must not score healthy.
func (ad *AllDebrid) CheckFile(ctx context.Context, _, link string) error {
	form := url.Values{}
	form.Add("link[]", link)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ad.Host+allDebridLinkInfosEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("%w: alldebrid check: building request: %w", types.ErrAvailabilityIndeterminate, err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := ad.repairClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: alldebrid check: transport error: %w", types.ErrAvailabilityIndeterminate, err)
	}
	defer resp.Body.Close()

	var data LinkInfosResponse
	if err := decodeAllDebridResponse(resp, &data); err != nil {
		return fmt.Errorf("%w: alldebrid check: %w", types.ErrAvailabilityIndeterminate, err)
	}
	if len(data.Data.Infos) != 1 {
		return fmt.Errorf("%w: alldebrid check: expected one link info, got %d", types.ErrAvailabilityIndeterminate, len(data.Data.Infos))
	}
	if linkErr := data.Data.Infos[0].Error; linkErr != nil {
		return fmt.Errorf("%w: %s: %s", customerror.HosterUnavailableError, linkErr.Code, linkErr.Message)
	}
	return nil
}

func (ad *AllDebrid) GetAvailableSlots() (int, error) {
	// AllDebrid exposes no endpoint reporting remaining magnet capacity —
	// verified against the live API, not just this comment: /v4/user carries
	// only per-file-hoster traffic quotas, and the limitSimuDl field the docs
	// describe is absent from all 52 hosts in practice.
	//
	// Say so rather than guessing. Admission falls back to AllDebrid's own
	// refusal (MAGNET_TOO_MANY_ACTIVE), which is authoritative and current in a
	// way a local constant can never be.
	return 0, types.ErrAvailableSlotsUnknown
}

func (ad *AllDebrid) GetProfile() (*types.Profile, error) {
	if ad.Profile != nil {
		return ad.Profile, nil
	}
	var res UserProfileResponse

	_, err := ad.doRequest(allDebridUserEndpoint, nil, &res)
	if err != nil {
		return nil, err
	}
	userData := res.Data.User
	expiration := time.Unix(userData.PremiumUntil, 0)
	profile := &types.Profile{
		Id:         1,
		Name:       ad.config.Name,
		Username:   userData.Username,
		Email:      userData.Email,
		Points:     userData.FidelityPoints,
		Premium:    userData.PremiumUntil,
		Expiration: expiration,
	}
	if userData.IsPremium {
		profile.Type = "premium"
	} else if userData.IsTrial {
		profile.Type = "trial"
	} else {
		profile.Type = "free"
	}
	ad.Profile = profile
	return profile, nil
}

func (ad *AllDebrid) AccountManager() *account.Manager {
	return ad.accountsManager
}

func (ad *AllDebrid) syncAccount(account *account.Account) error {
	return nil
}

func (ad *AllDebrid) SyncAccounts() {
	ad.accountsManager.Sync(ad.syncAccount)
}

func (ad *AllDebrid) deleteLink(account *account.Account, downloadLink types.DownloadLink) error {
	_, err := ad.doAccountRequest(context.Background(), account, allDebridUserLinksDeleteEndpoint, map[string]string{"links": downloadLink.Link}, nil)
	if err != nil {
		return err
	}
	return nil
}

func (ad *AllDebrid) DeleteLink(downloadLink types.DownloadLink) error {
	return ad.accountsManager.DeleteDownloadLink(downloadLink, ad.deleteLink)
}

// SpeedTest measures API latency and download speed using cached links
func (ad *AllDebrid) SpeedTest(ctx context.Context) types.SpeedTestResult {
	result := types.SpeedTestResult{
		Provider: ad.config.Name,
		TestedAt: time.Now(),
	}

	start := time.Now()
	_, err := ad.doRequest(allDebridUserEndpoint, nil, nil)
	latency := time.Since(start)

	if err != nil {
		result.Error = fmt.Sprintf("latency test failed: %v", err)
		return result
	}

	result.LatencyMs = latency.Milliseconds()

	// Try to measure download speed using a cached link
	current := ad.accountsManager.Current()
	if current == nil {
		return result // Latency only
	}

	link, found := current.GetRandomLink()
	if !found || link.DownloadLink == "" {
		return result // Latency only
	}

	// Download first 1MB to measure speed
	const downloadSize = 1 * 1024 * 1024 // 1MB
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link.DownloadLink, nil)
	if err != nil {
		return result
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", downloadSize-1))

	downloadStart := time.Now()
	dlResp, err := current.Client().Do(req)
	if err != nil {
		return result
	}
	defer dlResp.Body.Close()

	data, err := io.ReadAll(dlResp.Body)
	downloadDuration := time.Since(downloadStart)

	if err != nil || len(data) == 0 {
		return result
	}

	result.BytesRead = int64(len(data))
	if downloadDuration.Seconds() > 0 {
		result.SpeedMBps = float64(result.BytesRead) / downloadDuration.Seconds() / (1024 * 1024)
	}

	return result
}

func (ad *AllDebrid) SupportsCheck() bool {
	return true
}
