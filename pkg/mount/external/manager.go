package external

import (
	"context"
	"fmt"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/rclone"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

type Manager struct {
	manager       *manager.Manager
	client        *rclone.Client
	logger        zerolog.Logger
	webdavEnabled bool
}

// NewManager creates a new external rclone manager
// This does nothing, just a placeholder to satisfy the interface
func NewManager(manager *manager.Manager) *Manager {
	_logger := logger.New("external")
	cfg := config.Get()
	rcloneClient := rclone.NewClient(
		cfg.Mount.ExternalRclone.RCUrl,
		cfg.Mount.ExternalRclone.RCUsername,
		cfg.Mount.ExternalRclone.RCPassword,
		_logger,
	)
	m := &Manager{
		manager:       manager,
		logger:        _logger,
		client:        rcloneClient,
		webdavEnabled: !cfg.DisableWebDav,
	}
	return m
}

func (m *Manager) Start(ctx context.Context) error {
	if !m.webdavEnabled {
		return fmt.Errorf("webdav is not enabled")
	}
	return nil
}

func (m *Manager) Stop() error {
	return nil
}

func (m *Manager) Refresh(dirs []string) error {
	return m.client.Refresh(context.Background(), dirs, "")
}

// ForgetPath drops one cached node from the external rclone VFS. See
// rclone.Client.Forget for why refreshing the parent group is not enough.
func (m *Manager) ForgetPath(path string) error {
	return m.client.Forget(context.Background(), path, "")
}

// RefreshContents makes rclone re-read the folders. It then sees the new size and
// modification time of a changed file, and drops what it cached of the file when
// that is opened next. Forgetting the folder is not enough for that.
func (m *Manager) RefreshContents(folders []string) (int, error) {
	return 0, m.client.RefreshDirs(context.Background(), folders, "")
}

func (m *Manager) IsReady() bool {
	return true
}

func (m *Manager) Type() string {
	return "external"
}
