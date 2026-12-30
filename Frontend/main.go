package main

import (
	"embed"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/engine"
	"github.com/wailsapp/wails/v3/pkg/application"
)

//go:embed all:frontend/dist
var assets embed.FS

func init() {
	application.RegisterEvent[Progress]("job:progress")
	application.RegisterEvent[Job]("job:status")
	application.RegisterEvent[string]("job:deleted")
	application.RegisterEvent[bool]("jobs:refresh")
}

func desktopConfig() (config.Config, error) {
	cfg := config.DefaultConfig()
	home, err := os.UserHomeDir()
	if err != nil {
		return cfg, err
	}
	data, err := os.UserConfigDir()
	if err != nil {
		return cfg, err
	}
	switch runtime.GOOS {
	case "linux":
		data = os.Getenv("XDG_DATA_HOME")
		if !filepath.IsAbs(data) {
			data = filepath.Join(home, ".local", "share")
		}
	case "windows":
		if local := os.Getenv("LOCALAPPDATA"); filepath.IsAbs(local) {
			data = local
		}
	}
	cfg.DownloadDir = filepath.Join(home, "Downloads", "Downloader")
	cfg.MetadataDir = filepath.Join(data, "Downloader")
	return cfg, nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	log.SetOutput(engine.HTTPDiagnostics{Logger: logger, Message: "HTTP client diagnostic"})
	cfg, err := desktopConfig()
	if err != nil {
		log.Fatal(err)
	}
	service := &Downloads{cfg: cfg}
	app := application.New(application.Options{
		Name:        "Downloader",
		Description: "Download manager",
		Services:    []application.Service{application.NewService(service)},
		Assets:      application.AssetOptions{Handler: application.AssetFileServerFS(assets)},
		Mac:         application.MacOptions{ApplicationShouldTerminateAfterLastWindowClosed: true},
	})
	service.app = app
	app.Window.NewWithOptions(application.WebviewWindowOptions{
		Title: "Downloader",
		Width: 1024, Height: 690,
		MinWidth: 650, MinHeight: 480,
		BackgroundColour: application.NewRGB(248, 249, 247),
		URL:              "/",
	})
	if err := app.Run(); err != nil {
		log.Fatal(err)
	}
}
