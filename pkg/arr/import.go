package arr

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	gourl "net/url"
)

type ImportResponseSchema struct {
	Path         string `json:"path"`
	RelativePath string `json:"relativePath"`
	FolderName   string `json:"folderName"`
	Name         string `json:"name"`
	Size         int    `json:"size"`
	Series       struct {
		Id int `json:"id"`
	} `json:"series"`
	Movie struct {
		Id int `json:"id"`
	} `json:"movie"`
	SeasonNumber int `json:"seasonNumber"`
	Episodes     []struct {
		Id int `json:"id"`
	} `json:"episodes"`
	ReleaseGroup string          `json:"releaseGroup"`
	Quality      json.RawMessage `json:"quality"`
	Languages    []struct {
		Id   int    `json:"id"`
		Name string `json:"name"`
	} `json:"languages"`
	QualityWeight     int    `json:"qualityWeight"`
	CustomFormats     []any  `json:"customFormats"`
	CustomFormatScore int    `json:"customFormatScore"`
	IndexerFlags      int    `json:"indexerFlags"`
	ReleaseType       string `json:"releaseType"`
	Rejections        []struct {
		Reason string `json:"reason"`
		Type   string `json:"type"`
	} `json:"rejections"`
	Id int `json:"id"`
}

// ManualImportRequestFile is one file of a ManualImport command. Quality is
// passed through untouched: Sonarr and Radarr shape it differently.
type ManualImportRequestFile struct {
	DownloadId   string          `json:"downloadId"`
	FolderName   string          `json:"folderName"`
	Path         string          `json:"path"`
	MovieId      int             `json:"movieId,omitzero"`
	SeriesId     int             `json:"seriesId,omitzero"`
	SeasonNumber int             `json:"seasonNumber,omitzero"`
	EpisodeIds   []int           `json:"episodeIds,omitempty"`
	Quality      json.RawMessage `json:"quality"`
	Languages    []struct {
		Id   int    `json:"id"`
		Name string `json:"name"`
	} `json:"languages"`
	ReleaseGroup      string `json:"releaseGroup"`
	CustomFormats     []any  `json:"customFormats"`
	CustomFormatScore int    `json:"customFormatScore"`
	IndexerFlags      int    `json:"indexerFlags"`
	ReleaseType       string `json:"releaseType,omitempty"`
	Rejections        []struct {
		Reason string `json:"reason"`
		Type   string `json:"type"`
	} `json:"rejections"`
}

type ManualImportRequestSchema struct {
	Name       string                    `json:"name"`
	Files      []ManualImportRequestFile `json:"files"`
	ImportMode string                    `json:"importMode"`
}

// errImportRefused marks a manual import we declined to submit because the arr's
// own lookup gave us nothing importable. Asking again gives the same answer
// until the queue item changes, and every lookup makes the arr scan the files.
var errImportRefused = errors.New("manual import refused")

func (a *Arr) Import(downloadID string) (io.ReadCloser, error) {
	query := gourl.Values{}
	query.Add("downloadId", downloadID)
	url := "api/v3/manualimport" + "?" + query.Encode()
	var data []ImportResponseSchema
	resp, err := a.Request(http.MethodGet, url, nil, &data)
	if err != nil {
		return nil, fmt.Errorf("failed to import: %w", err)
	}
	if resp == nil {
		return nil, fmt.Errorf("failed to import: manual-import lookup returned no response")
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, fmt.Errorf("failed to import: manual-import lookup failed: %s", resp.Status)
	}
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: no files found for download %q", errImportRefused, downloadID)
	}
	files := make([]ManualImportRequestFile, 0, len(data))
	for _, d := range data {
		if a.Type == Radarr && d.Movie.Id <= 0 {
			return nil, fmt.Errorf("%w: no movie matched for %q", errImportRefused, d.Path)
		}
		if len(d.Quality) == 0 || string(d.Quality) == "null" {
			return nil, fmt.Errorf("%w: no quality returned for %q", errImportRefused, d.Path)
		}
		var episodesIds []int
		for _, e := range d.Episodes {
			episodesIds = append(episodesIds, e.Id)
		}
		file := ManualImportRequestFile{
			DownloadId:        downloadID,
			Path:              d.Path,
			FolderName:        d.FolderName,
			MovieId:           d.Movie.Id,
			SeriesId:          d.Series.Id,
			SeasonNumber:      d.SeasonNumber,
			EpisodeIds:        episodesIds,
			Quality:           d.Quality,
			Languages:         d.Languages,
			ReleaseGroup:      d.ReleaseGroup,
			CustomFormats:     d.CustomFormats,
			CustomFormatScore: d.CustomFormatScore,
			IndexerFlags:      d.IndexerFlags,
			ReleaseType:       d.ReleaseType,
			Rejections:        d.Rejections,
		}
		files = append(files, file)
	}

	request := ManualImportRequestSchema{
		Name:       "ManualImport",
		Files:      files,
		ImportMode: "copy",
	}

	url = "api/v3/command"
	resp, err = a.Request(http.MethodPost, url, request, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to import: %w", err)
	}
	if resp == nil {
		return nil, fmt.Errorf("failed to import: command returned no response")
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, fmt.Errorf("failed to import: command failed: %s", resp.Status)
	}
	return resp.Body, nil
}
