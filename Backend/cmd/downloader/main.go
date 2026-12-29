package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/Adnanoff029/Downloader/internal/api"
	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := config.Load(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = run(ctx, cfg, logger)
	stop()
	if err != nil {
		logger.Error("backend stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	if err := cfg.PrepareDirectories(); err != nil {
		return err
	}

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   cfg.ConnectTimeout,
		KeepAlive: cfg.TCPKeepAlive,
	}).DialContext
	transport.TLSHandshakeTimeout = cfg.TLSHandshakeTimeout
	transport.ResponseHeaderTimeout = cfg.ResponseHeaderTimeout

	client := &http.Client{Transport: transport}
	defer client.CloseIdleConnections()

	downloads, err := loadDownloadManager(cfg, client)
	if err != nil {
		return err
	}
	defer downloads.Shutdown()

	listener, err := net.Listen("tcp", cfg.ListenAddress)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.ListenAddress, err)
	}
	defer listener.Close()

	if ctx.Err() != nil {
		return nil
	}
	if err := downloads.StartQueued(); err != nil {
		return fmt.Errorf("start restored downloads: %w", err)
	}

	server := &http.Server{
		Handler:           api.NewHandler(downloads, os.Getenv("DOWNLOADER_API_TOKEN"), cfg.FrontendOrigin),
		ReadHeaderTimeout: cfg.ReadHeaderTimeout,
		IdleTimeout:       cfg.IdleTimeout,
		MaxHeaderBytes:    cfg.MaxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}
	server.RegisterOnShutdown(downloads.CloseSubscriptions)
	logger.Info("backend starting",
		"listen", listener.Addr().String(),
		"download_dir", cfg.DownloadDir,
		"metadata_dir", cfg.MetadataDir,
		"max_active", cfg.MaxActive,
		"connect_timeout", cfg.ConnectTimeout.String(),
		"tcp_keep_alive", cfg.TCPKeepAlive.String(),
		"tls_handshake_timeout", cfg.TLSHandshakeTimeout.String(),
		"response_header_timeout", cfg.ResponseHeaderTimeout.String(),
		"transfer_idle_timeout", cfg.TransferIdleTimeout.String(),
		"checkpoint_interval", cfg.CheckpointInterval.String(),
		"read_header_timeout", cfg.ReadHeaderTimeout.String(),
		"max_header_bytes", cfg.MaxHeaderBytes,
		"idle_timeout", cfg.IdleTimeout.String(),
		"shutdown_timeout", cfg.ShutdownTimeout.String(),
	)
	return serve(ctx, server, listener, cfg, logger)
}

func loadDownloadManager(cfg config.Config, client *http.Client) (*manager.Manager, error) {
	path := filepath.Join(cfg.MetadataDir, store.SnapshotFilename)
	return manager.OpenPersistentManager(path, cfg.MaxActive, client, cfg.DownloadDir, cfg.TransferIdleTimeout, cfg.CheckpointInterval)
}

func serve(ctx context.Context, server *http.Server, listener net.Listener, cfg config.Config, logger *slog.Logger) error {
	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	select {
	case err := <-result:
		return fmt.Errorf("serve HTTP: %w", err)
	case <-ctx.Done():
		logger.Info("backend shutting down")
	}
	// The signal context is already canceled; shutdown needs its own deadline.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	shutdownErr := server.Shutdown(shutdownCtx)
	if shutdownErr != nil {
		// Ensure active connections are closed even when graceful draining expires.
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}
	serveErr := <-result
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	if err := errors.Join(shutdownErr, serveErr); err != nil {
		return fmt.Errorf("shutdown HTTP server: %w", err)
	}
	logger.Info("backend stopped")
	return nil
}
