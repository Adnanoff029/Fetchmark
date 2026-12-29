package handlers

import (
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"time"

	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/model"
)

const (
	eventStreamContentType = "text/event-stream"
	eventConnected         = ": connected\n\n"
	eventHeartbeat         = ": heartbeat\n\n"
	eventHeartbeatInterval = 15 * time.Second
	eventWriteTimeout      = 5 * time.Second
)

type DownloadJobs interface {
	EnqueueWithSHA256(id, sourceURL, destination string, expected *model.SHA256Digest) error
	Get(id string) (model.Download, bool)
	List() []model.Download
	Pause(id string) error
	Resume(id string) error
	Cancel(id string) error
	Retry(id string) error
	Delete(id string) error
	Subscribe() (<-chan manager.Event, func())
}

type Handler struct {
	downloads DownloadJobs
}

func New(downloads DownloadJobs) *Handler {
	return &Handler{downloads: downloads}
}

type DownloadResponse struct {
	ID              string       `json:"id"`
	Destination     string       `json:"destination"`
	Status          model.Status `json:"status"`
	DownloadedBytes int64        `json:"downloaded_bytes"`
	TotalBytes      *int64       `json:"total_bytes"`
}

func newDownloadResponse(job model.Download) DownloadResponse {
	return DownloadResponse{
		ID:              job.ID,
		Destination:     job.Destination,
		Status:          job.Status,
		DownloadedBytes: job.DownloadedBytes,
		TotalBytes:      job.TotalBytes,
	}
}

type ErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeActionResult(w http.ResponseWriter, r *http.Request, err error, action, conflictMessage string) {
	switch {
	case err == nil:
		w.Header().Set("Location", path.Dir(r.URL.EscapedPath()))
		w.Header().Set("Access-Control-Expose-Headers", "Location")
		w.WriteHeader(http.StatusAccepted)
	case errors.Is(err, manager.ErrDownloadNotFound):
		WriteError(w, http.StatusNotFound, "download_not_found", "Download not found")
	case errors.Is(err, manager.ErrInvalidState):
		WriteError(w, http.StatusConflict, "invalid_state", conflictMessage)
	case errors.Is(err, manager.ErrQueueFull):
		WriteError(w, http.StatusServiceUnavailable, "queue_full", "Download queue is full")
	default:
		WriteError(w, http.StatusInternalServerError, "download_"+action+"_failed", "Could not "+action+" download")
	}
}

func WriteError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, struct {
		Error ErrorDetail `json:"error"`
	}{Error: ErrorDetail{Code: code, Message: message}})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
