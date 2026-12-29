package config

import (
	"errors"
	"flag"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadDefaultsAndOverrides(t *testing.T) {
	cfg, err := Load(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddress != "127.0.0.1:8080" || cfg.MaxActive != 3 || !filepath.IsAbs(cfg.DownloadDir) || !filepath.IsAbs(cfg.MetadataDir) {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
	if cfg.TransferIdleTimeout != 30*time.Second {
		t.Fatalf("unexpected transfer idle timeout default: %v", cfg.TransferIdleTimeout)
	}
	if cfg.CheckpointInterval != 5*time.Second {
		t.Fatalf("unexpected checkpoint interval default: %v", cfg.CheckpointInterval)
	}
	if cfg.TCPKeepAlive != 30*time.Second || cfg.MaxHeaderBytes != 16<<10 {
		t.Fatalf("unexpected network defaults: keep-alive=%v, header limit=%d", cfg.TCPKeepAlive, cfg.MaxHeaderBytes)
	}
	cfg, err = Load([]string{
		"-listen", "[::1]:0", "-max-active", "5", "-connect-timeout", "2s",
		"-transfer-idle-timeout", "3s", "-checkpoint-interval", "7s", "-download-dir", t.TempDir(),
		"-tcp-keep-alive", "45s", "-max-header-bytes", "8192", "-frontend-origin", "http://localhost:5173",
	}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ListenAddress != "[::1]:0" || cfg.MaxActive != 5 || cfg.ConnectTimeout != 2*time.Second || cfg.FrontendOrigin != "http://localhost:5173" {
		t.Fatalf("overrides not applied: %+v", cfg)
	}
	if cfg.TransferIdleTimeout != 3*time.Second || cfg.IdleTimeout != 60*time.Second {
		t.Fatalf("transfer and server idle timeouts must be independent: %+v", cfg)
	}
	if cfg.CheckpointInterval != 7*time.Second {
		t.Fatalf("checkpoint interval = %v, want 7s", cfg.CheckpointInterval)
	}
	if cfg.TCPKeepAlive != 45*time.Second || cfg.MaxHeaderBytes != 8192 {
		t.Fatalf("network overrides not applied: keep-alive=%v, header limit=%d", cfg.TCPKeepAlive, cfg.MaxHeaderBytes)
	}
}

func TestLoadRejectsInvalidConfiguration(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"public bind", []string{"-listen", "0.0.0.0:8080"}, "loopback IP"},
		{"unspecified host", []string{"-listen", ":8080"}, "loopback IP"},
		{"hostname", []string{"-listen", "example.com:8080"}, "loopback IP"},
		{"missing port", []string{"-listen", "127.0.0.1"}, "IP and port"},
		{"invalid port", []string{"-listen", "127.0.0.1:65536"}, "port must"},
		{"wildcard frontend origin", []string{"-frontend-origin", "*"}, "HTTP or HTTPS origin"},
		{"frontend origin with path", []string{"-frontend-origin", "http://localhost:5173/"}, "HTTP or HTTPS origin"},
		{"zero workers", []string{"-max-active", "0"}, "at least 1"},
		{"empty directory", []string{"-download-dir", " "}, "must not be empty"},
		{"same directory", []string{"-download-dir", "data", "-metadata-dir", "./data"}, "different directories"},
		{"positional argument", []string{"extra"}, "positional"},
		{"bad duration", []string{"-connect-timeout", "oops"}, "invalid value"},
		{"unknown flag", []string{"-unknown"}, "flag provided but not defined"},
		{"negative transfer idle timeout", []string{"-transfer-idle-timeout", "-1s"}, "-transfer-idle-timeout must be greater than zero"},
		{"negative checkpoint interval", []string{"-checkpoint-interval", "-1s"}, "-checkpoint-interval must be greater than zero"},
		{"negative TCP keep-alive", []string{"-tcp-keep-alive", "-1s"}, "-tcp-keep-alive must be greater than zero"},
		{"zero header limit", []string{"-max-header-bytes", "0"}, "-max-header-bytes must be at least 1"},
	}
	for _, name := range []string{
		"connect-timeout", "tcp-keep-alive", "tls-handshake-timeout", "response-header-timeout", "read-header-timeout",
		"idle-timeout", "shutdown-timeout", "transfer-idle-timeout", "checkpoint-interval",
	} {
		cases = append(cases, struct {
			name string
			args []string
			want string
		}{name, []string{"-" + name, "0s"}, "greater than zero"})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(tc.args, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want containing %q", err, tc.want)
			}
		})
	}
}

func TestHelp(t *testing.T) {
	_, err := Load([]string{"-help"}, io.Discard)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp, got %v", err)
	}
}

func TestPrepareDirectories(t *testing.T) {
	root := t.TempDir()
	cfg, err := Load([]string{"-download-dir", filepath.Join(root, "downloads"), "-metadata-dir", filepath.Join(root, "metadata")}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // Existing directories must also be accepted without leaving probes.
		if err := cfg.PrepareDirectories(); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{cfg.DownloadDir, cfg.MetadataDir} {
		entries, err := os.ReadDir(path)
		if err != nil || len(entries) != 0 {
			t.Fatalf("directory %q: entries=%v, error=%v", path, entries, err)
		}
	}
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg.DownloadDir = file
	if err := cfg.PrepareDirectories(); err == nil {
		t.Fatal("expected an error when a file occupies the directory path")
	}
}
