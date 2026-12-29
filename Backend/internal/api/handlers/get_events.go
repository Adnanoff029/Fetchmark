package handlers

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/model"
)

type eventResponse struct {
	ID     string       `json:"id"`
	Status model.Status `json:"status,omitempty"`
}

type progressResponse struct {
	ID               string   `json:"id"`
	DownloadedBytes  int64    `json:"downloaded_bytes"`
	TotalBytes       *int64   `json:"total_bytes"`
	BytesPerSecond   *float64 `json:"bytes_per_second,omitempty"`
	PercentCompleted *float64 `json:"percent_completed,omitempty"`
	ETASeconds       *float64 `json:"eta_seconds,omitempty"`
}

func (h *Handler) GetEvents(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", eventStreamContentType)
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}

	ch, unsubscribe := h.downloads.Subscribe()
	defer unsubscribe()
	controller := http.NewResponseController(w)
	if err := writeEventFrame(w, controller, eventConnected); err != nil {
		return
	}

	heartbeat := time.NewTicker(eventHeartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if err := writeEventFrame(w, controller, eventHeartbeat); err != nil {
				return
			}
		case event, ok := <-ch:
			if !ok {
				return
			}
			frame, err := encodeEvent(event)
			if err != nil {
				return
			}
			if err := writeEventFrame(w, controller, frame); err != nil {
				return
			}
		}
	}
}

func encodeEvent(event manager.Event) (string, error) {
	var payload any
	switch event.Kind {
	case manager.EventStatus:
		payload = eventResponse{ID: event.DownloadID, Status: event.Status}
	case manager.EventDeleted:
		payload = eventResponse{ID: event.DownloadID}
	case manager.EventProgress:
		progress := event.Progress
		if progress == nil {
			return "", errors.New("missing progress snapshot")
		}
		response := progressResponse{
			ID:              event.DownloadID,
			DownloadedBytes: progress.DownloadedBytes,
			TotalBytes:      progress.TotalBytes,
		}
		if progress.SpeedAvailable {
			response.BytesPerSecond = &progress.BytesPerSecond
		}
		if progress.PercentAvailable {
			response.PercentCompleted = &progress.PercentCompleted
		}
		if progress.ETAAvailable {
			response.ETASeconds = &progress.ETASeconds
		}
		payload = response
	default:
		return "", errors.New("unknown download event")
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	return "event: " + string(event.Kind) + "\ndata: " + string(data) + "\n\n", nil
}

func writeEventFrame(w http.ResponseWriter, controller *http.ResponseController, frame string) error {
	// Bound each write, then clear the deadline while waiting for the next event.
	err := controller.SetWriteDeadline(time.Now().Add(eventWriteTimeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	if _, err := io.WriteString(w, frame); err != nil {
		return err
	}
	if err := controller.Flush(); err != nil {
		return err
	}
	if err == nil {
		return controller.SetWriteDeadline(time.Time{})
	}
	return nil
}
