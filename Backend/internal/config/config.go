// Package config loads and validates backend startup configuration.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Adnanoff029/Downloader/internal/fsstate"
	"github.com/Adnanoff029/Downloader/internal/model"
)

type Config struct {
	ListenAddress         string
	FrontendOrigin        string
	AllowPrivateNetwork   bool
	DownloadDir           string
	MetadataDir           string
	MaxActive             int
	MaxQueued             int
	MaxConns              int
	MaxConnsPerHost       int
	ParallelWorkers       int
	ConnectTimeout        time.Duration
	TCPKeepAlive          time.Duration
	TLSHandshakeTimeout   time.Duration
	ResponseHeaderTimeout time.Duration
	ReadHeaderTimeout     time.Duration
	MaxHeaderBytes        int
	IdleTimeout           time.Duration
	ShutdownTimeout       time.Duration
	TransferIdleTimeout   time.Duration
	CheckpointInterval    time.Duration
	Retry                 RetryPolicy
}

type RetryPolicy struct {
	MaxRetries   int
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxRetries: 3, InitialDelay: time.Second, MaxDelay: 30 * time.Second}
}

func (p RetryPolicy) Validate() error {
	if p.MaxRetries < 0 {
		return errors.New("-max-retries must be non-negative")
	}
	if p.InitialDelay <= 0 {
		return errors.New("-retry-initial-delay must be greater than zero")
	}
	if p.MaxDelay < p.InitialDelay {
		return errors.New("-retry-max-delay must be at least -retry-initial-delay")
	}
	return nil
}

// DefaultConfig returns the startup defaults before flag overrides and path resolution.
func DefaultConfig() Config {
	return Config{
		ListenAddress:         "127.0.0.1:8080",
		FrontendOrigin:        "",
		AllowPrivateNetwork:   true,
		DownloadDir:           "./downloads",
		MetadataDir:           "./.downloader",
		MaxActive:             3,
		MaxQueued:             100,
		MaxConns:              8,
		MaxConnsPerHost:       2,
		ParallelWorkers:       1,
		ConnectTimeout:        10 * time.Second,
		TCPKeepAlive:          30 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ReadHeaderTimeout:     5 * time.Second,
		MaxHeaderBytes:        16 << 10,
		IdleTimeout:           60 * time.Second,
		ShutdownTimeout:       10 * time.Second,
		TransferIdleTimeout:   30 * time.Second,
		CheckpointInterval:    5 * time.Second,
		Retry:                 DefaultRetryPolicy(),
	}
}

// Load parses flags and returns validated configuration with absolute paths.
// It does not create directories or start network services.
func Load(args []string, output io.Writer) (Config, error) {
	cfg := DefaultConfig()
	flags := flag.NewFlagSet("downloader", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.ListenAddress, "listen", cfg.ListenAddress, "loopback IP address and port (IPv6: [::1]:8080)")
	flags.StringVar(&cfg.FrontendOrigin, "frontend-origin", cfg.FrontendOrigin, "allowed HTTP or HTTPS browser origin, such as http://localhost:5173")
	flags.BoolVar(&cfg.AllowPrivateNetwork, "allow-private-network", cfg.AllowPrivateNetwork, "allow local and private-network downloads (false requires direct public IP connections)")
	flags.StringVar(&cfg.DownloadDir, "download-dir", cfg.DownloadDir, "directory for downloaded files")
	flags.StringVar(&cfg.MetadataDir, "metadata-dir", cfg.MetadataDir, "directory for backend metadata")
	flags.IntVar(&cfg.MaxActive, "max-active", cfg.MaxActive, "maximum number of active downloads")
	flags.IntVar(&cfg.MaxQueued, "max-queued", cfg.MaxQueued, "maximum number of waiting downloads")
	flags.IntVar(&cfg.MaxConns, "max-conns", cfg.MaxConns, "maximum outbound HTTP connections across all hosts")
	flags.IntVar(&cfg.MaxConnsPerHost, "max-conns-per-host", cfg.MaxConnsPerHost, "maximum outbound HTTP connections per host")
	flags.IntVar(&cfg.ParallelWorkers, "parallel-workers", cfg.ParallelWorkers, "maximum range workers per download (1 uses a single stream)")
	flags.DurationVar(&cfg.ConnectTimeout, "connect-timeout", cfg.ConnectTimeout, "outbound connection timeout")
	flags.DurationVar(&cfg.TCPKeepAlive, "tcp-keep-alive", cfg.TCPKeepAlive, "outbound TCP keep-alive interval")
	flags.DurationVar(&cfg.TLSHandshakeTimeout, "tls-handshake-timeout", cfg.TLSHandshakeTimeout, "outbound TLS handshake timeout")
	flags.DurationVar(&cfg.ResponseHeaderTimeout, "response-header-timeout", cfg.ResponseHeaderTimeout, "outbound response header timeout")
	flags.DurationVar(&cfg.ReadHeaderTimeout, "read-header-timeout", cfg.ReadHeaderTimeout, "incoming request header timeout")
	flags.IntVar(&cfg.MaxHeaderBytes, "max-header-bytes", cfg.MaxHeaderBytes, "maximum size of incoming HTTP request headers in bytes")
	flags.DurationVar(&cfg.IdleTimeout, "idle-timeout", cfg.IdleTimeout, "incoming keep-alive idle timeout")
	flags.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "graceful shutdown deadline")
	flags.DurationVar(&cfg.TransferIdleTimeout, "transfer-idle-timeout", cfg.TransferIdleTimeout, "maximum time waiting for download data during a body read")
	flags.DurationVar(&cfg.CheckpointInterval, "checkpoint-interval", cfg.CheckpointInterval, "minimum interval between active download checkpoint attempts")
	flags.IntVar(&cfg.Retry.MaxRetries, "max-retries", cfg.Retry.MaxRetries, "automatic retries per download (0 disables retries)")
	flags.DurationVar(&cfg.Retry.InitialDelay, "retry-initial-delay", cfg.Retry.InitialDelay, "initial retry backoff before jitter")
	flags.DurationVar(&cfg.Retry.MaxDelay, "retry-max-delay", cfg.Retry.MaxDelay, "maximum delay for automatic retries, including Retry-After")
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	if flags.NArg() != 0 {
		return Config{}, errors.New("unexpected positional arguments; use -help for supported flags")
	}
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (cfg *Config) validate() error {
	host, port, err := net.SplitHostPort(cfg.ListenAddress)
	if err != nil {
		return fmt.Errorf("-listen must be a loopback IP and port, such as 127.0.0.1:8080: %w", err)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() || ip.Zone() != "" {
		return errors.New("-listen requires a loopback IP literal (127.0.0.1 or ::1)")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 0 || n > 65535 {
		return errors.New("-listen port must be between 0 and 65535 (0 selects an available port)")
	}
	if cfg.FrontendOrigin != "" {
		origin, err := url.Parse(cfg.FrontendOrigin)
		if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Hostname() == "" ||
			cfg.FrontendOrigin != origin.Scheme+"://"+origin.Host {
			return errors.New("-frontend-origin must be an HTTP or HTTPS origin, such as http://localhost:5173")
		}
	}
	if cfg.MaxActive < 1 {
		return errors.New("-max-active must be at least 1")
	}
	if cfg.MaxQueued < 1 {
		return errors.New("-max-queued must be at least 1")
	}
	if cfg.MaxConns < 1 {
		return errors.New("-max-conns must be at least 1")
	}
	if cfg.MaxConnsPerHost < 1 {
		return errors.New("-max-conns-per-host must be at least 1")
	}
	if cfg.ParallelWorkers < 1 || cfg.ParallelWorkers > model.MaxParallelRanges {
		return fmt.Errorf("-parallel-workers must be between 1 and %d", model.MaxParallelRanges)
	}
	if err := cfg.Retry.Validate(); err != nil {
		return err
	}
	if cfg.MaxHeaderBytes < 1 {
		return errors.New("-max-header-bytes must be at least 1")
	}
	for _, item := range []struct {
		name  string
		value time.Duration
	}{
		{"connect-timeout", cfg.ConnectTimeout},
		{"tcp-keep-alive", cfg.TCPKeepAlive},
		{"tls-handshake-timeout", cfg.TLSHandshakeTimeout},
		{"response-header-timeout", cfg.ResponseHeaderTimeout},
		{"read-header-timeout", cfg.ReadHeaderTimeout},
		{"idle-timeout", cfg.IdleTimeout},
		{"shutdown-timeout", cfg.ShutdownTimeout},
		{"transfer-idle-timeout", cfg.TransferIdleTimeout},
		{"checkpoint-interval", cfg.CheckpointInterval},
	} {
		if item.value <= 0 {
			return fmt.Errorf("-%s must be greater than zero", item.name)
		}
	}
	for _, item := range []struct {
		name string
		path *string
	}{
		{"download-dir", &cfg.DownloadDir},
		{"metadata-dir", &cfg.MetadataDir},
	} {
		if strings.TrimSpace(*item.path) == "" {
			return fmt.Errorf("-%s must not be empty", item.name)
		}
		absolute, err := filepath.Abs(*item.path)
		if err != nil {
			return fmt.Errorf("resolve -%s: %w", item.name, err)
		}
		*item.path = absolute
	}
	if cfg.DownloadDir == cfg.MetadataDir {
		return errors.New("-download-dir and -metadata-dir must be different directories")
	}
	return nil
}

// PrepareDirectories creates private directories and verifies that they accept writes.
// Existing directory permissions are preserved.
func (cfg Config) PrepareDirectories() error {
	for _, item := range []struct{ name, path string }{
		{"download", cfg.DownloadDir},
		{"metadata", cfg.MetadataDir},
	} {
		if err := prepareDirectory(item.path); err != nil {
			return fmt.Errorf("create %s directory %q: %w", item.name, item.path, err)
		}
		probe, err := os.CreateTemp(item.path, ".write-check-*")
		if err != nil {
			return fmt.Errorf("%s directory %q is not writable: %w", item.name, item.path, err)
		}
		closeErr := probe.Close()
		removeErr := os.Remove(probe.Name())
		if err := errors.Join(closeErr, removeErr); err != nil {
			return fmt.Errorf("clean up %s directory write check: %w", item.name, err)
		}
	}
	return nil
}

func prepareDirectory(path string) error {
	if path == "" {
		return errors.New("directory path is required")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	var missing []string
	for dir := path; ; dir = filepath.Dir(dir) {
		info, err := os.Stat(dir)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("%q is not a directory", dir)
			}
			break
		}
		if !errors.Is(err, os.ErrNotExist) || filepath.Dir(dir) == dir {
			return err
		}
		missing = append(missing, dir)
	}
	if len(missing) == 0 {
		return nil
	}
	if err := os.MkdirAll(path, 0o700); err != nil {
		return err
	}
	for _, dir := range missing {
		if err := fsstate.SyncDirectory(filepath.Dir(dir)); err != nil {
			return fmt.Errorf("sync parent of %q: %w", dir, err)
		}
	}
	return nil
}
