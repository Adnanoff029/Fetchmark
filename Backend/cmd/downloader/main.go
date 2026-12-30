package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/Adnanoff029/Downloader/internal/api"
	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/engine"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	// The HTTP transport can log raw response bytes through the standard logger.
	log.SetOutput(engine.HTTPDiagnostics{Logger: logger, Message: "HTTP client diagnostic"})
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

	client := engine.NewClient(cfg)
	defer client.CloseIdleConnections()

	downloads, err := engine.Open(cfg, client)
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
		ErrorLog:          log.New(engine.HTTPDiagnostics{Logger: logger, Message: "HTTP server diagnostic"}, "", 0),
	}
	server.RegisterOnShutdown(downloads.CloseSubscriptions)
	logger.Info("backend starting",
		"listen", listener.Addr().String(),
		"download_dir", cfg.DownloadDir,
		"metadata_dir", cfg.MetadataDir,
		"allow_private_network", cfg.AllowPrivateNetwork,
		"max_active", cfg.MaxActive,
		"max_queued", cfg.MaxQueued,
		"max_conns", cfg.MaxConns,
		"max_conns_per_host", cfg.MaxConnsPerHost,
		"parallel_workers", cfg.ParallelWorkers,
		"connect_timeout", cfg.ConnectTimeout.String(),
		"tcp_keep_alive", cfg.TCPKeepAlive.String(),
		"tls_handshake_timeout", cfg.TLSHandshakeTimeout.String(),
		"response_header_timeout", cfg.ResponseHeaderTimeout.String(),
		"transfer_idle_timeout", cfg.TransferIdleTimeout.String(),
		"checkpoint_interval", cfg.CheckpointInterval.String(),
		"max_retries", cfg.Retry.MaxRetries,
		"retry_initial_delay", cfg.Retry.InitialDelay.String(),
		"retry_max_delay", cfg.Retry.MaxDelay.String(),
		"read_header_timeout", cfg.ReadHeaderTimeout.String(),
		"max_header_bytes", cfg.MaxHeaderBytes,
		"idle_timeout", cfg.IdleTimeout.String(),
		"shutdown_timeout", cfg.ShutdownTimeout.String(),
	)
	return serve(ctx, server, listener, cfg, logger)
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
