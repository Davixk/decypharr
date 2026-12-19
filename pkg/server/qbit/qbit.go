package qbit

import (
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

type QBit struct {
	downloadFolder          string
	categories              []string
	alwaysRemoveTrackerURLS bool
	logger                  zerolog.Logger
	authLog                 *logger.RateLimitedLogger
	Tags                    []string
	manager                 *manager.Manager
}

func New(manager *manager.Manager) *QBit {
	cfg := config.Get()
	log := logger.New("qbit")
	return &QBit{
		downloadFolder:          cfg.DownloadFolder,
		categories:              cfg.Categories,
		alwaysRemoveTrackerURLS: cfg.AlwaysRmTrackerUrls,
		manager:                 manager,
		logger:                  log,
		authLog:                 logger.NewRateLimitedLogger(logger.WithLogger(log)),
	}
}
