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
)

type Config struct {
	ListenAddress         string
	FrontendOrigin        string
	DownloadDir           string
	MetadataDir           string
	MaxActive             int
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
}

// Load parses flags and returns validated configuration with absolute paths.
// It does not create directories or start network services.
func Load(args []string, output io.Writer) (Config, error) {
	var cfg Config
	flags := flag.NewFlagSet("downloader", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.ListenAddress, "listen", "127.0.0.1:8080", "loopback IP address and port (IPv6: [::1]:8080)")
	flags.StringVar(&cfg.FrontendOrigin, "frontend-origin", "", "allowed HTTP or HTTPS browser origin, such as http://localhost:5173")
	flags.StringVar(&cfg.DownloadDir, "download-dir", "./downloads", "directory for downloaded files")
	flags.StringVar(&cfg.MetadataDir, "metadata-dir", "./.downloader", "directory for backend metadata")
	flags.IntVar(&cfg.MaxActive, "max-active", 3, "maximum number of active downloads")
	flags.DurationVar(&cfg.ConnectTimeout, "connect-timeout", 10*time.Second, "outbound connection timeout")
	flags.DurationVar(&cfg.TCPKeepAlive, "tcp-keep-alive", 30*time.Second, "outbound TCP keep-alive interval")
	flags.DurationVar(&cfg.TLSHandshakeTimeout, "tls-handshake-timeout", 10*time.Second, "outbound TLS handshake timeout")
	flags.DurationVar(&cfg.ResponseHeaderTimeout, "response-header-timeout", 30*time.Second, "outbound response header timeout")
	flags.DurationVar(&cfg.ReadHeaderTimeout, "read-header-timeout", 5*time.Second, "incoming request header timeout")
	flags.IntVar(&cfg.MaxHeaderBytes, "max-header-bytes", 16<<10, "maximum size of incoming HTTP request headers in bytes")
	flags.DurationVar(&cfg.IdleTimeout, "idle-timeout", 60*time.Second, "incoming keep-alive idle timeout")
	flags.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", 10*time.Second, "graceful shutdown deadline")
	flags.DurationVar(&cfg.TransferIdleTimeout, "transfer-idle-timeout", 30*time.Second, "maximum time waiting for download data during a body read")
	flags.DurationVar(&cfg.CheckpointInterval, "checkpoint-interval", 5*time.Second, "minimum interval between active download checkpoint attempts")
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
