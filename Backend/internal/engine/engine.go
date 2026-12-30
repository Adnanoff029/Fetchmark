package engine

import (
	"log/slog"
	"net"
	"net/http"
	"path/filepath"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/store"
)

// net/http diagnostics can include raw request or response data. Keep the
// source of the diagnostic without copying the untrusted text into the log.
type HTTPDiagnostics struct {
	Logger  *slog.Logger
	Message string
}

func (d HTTPDiagnostics) Write(p []byte) (int, error) {
	d.Logger.Error(d.Message)
	return len(p), nil
}

func NewClient(cfg config.Config) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxConnsPerHost = cfg.MaxConnsPerHost
	limit := cfg.MaxConns
	if limit == 0 {
		limit = config.DefaultConfig().MaxConns
	}
	// Keep each slot to one socket even for dual-stack hosts.
	dialer := &net.Dialer{
		Timeout:       cfg.ConnectTimeout,
		KeepAlive:     cfg.TCPKeepAlive,
		FallbackDelay: -1,
	}
	if !cfg.AllowPrivateNetwork {
		// A proxy could resolve or connect to a different address on our behalf.
		transport.Proxy = nil
		dialer.Control = download.CheckPublicAddress
	}
	transport.DialContext = (&limitedDialer{
		slots:     make(chan struct{}, limit),
		transport: transport,
		dial:      dialer.DialContext,
	}).dialContext
	transport.TLSHandshakeTimeout = cfg.TLSHandshakeTimeout
	transport.ResponseHeaderTimeout = cfg.ResponseHeaderTimeout
	return &http.Client{Transport: transport}
}

func Open(cfg config.Config, client *http.Client) (*manager.Manager, error) {
	path := filepath.Join(cfg.MetadataDir, store.SnapshotFilename)
	downloads, err := manager.OpenPersistentManager(path, cfg.MaxActive, client, cfg.DownloadDir, cfg.TransferIdleTimeout, cfg.CheckpointInterval)
	if err != nil {
		return nil, err
	}
	if cfg.MaxQueued != 0 {
		if err := downloads.ConfigureQueueLimit(cfg.MaxQueued); err != nil {
			downloads.Shutdown()
			return nil, err
		}
	}
	if cfg.ParallelWorkers != 0 {
		if err := downloads.ConfigureParallelWorkers(cfg.ParallelWorkers); err != nil {
			downloads.Shutdown()
			return nil, err
		}
	}
	if cfg.Retry != (config.RetryPolicy{}) {
		if err := downloads.ConfigureRetries(cfg.Retry); err != nil {
			downloads.Shutdown()
			return nil, err
		}
	}
	return downloads, nil
}
