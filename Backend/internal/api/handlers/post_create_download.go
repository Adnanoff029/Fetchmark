package handlers

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/model"
)

type createDownloadRequest struct {
	SourceURL      string          `json:"source_url"`
	Destination    string          `json:"destination"`
	ExpectedSHA256 json.RawMessage `json:"expected_sha256"`
}

func (h *Handler) CreateDownload(w http.ResponseWriter, r *http.Request) {
	reader := http.MaxBytesReader(w, r.Body, maxCreateBodyBytes)
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var req *createDownloadRequest
	if err := decoder.Decode(&req); err != nil {
		writeCreateDownloadDecodeError(w, err)
		return
	}

	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF || req == nil {
		writeCreateDownloadDecodeError(w, err)
		return
	}

	if err := download.ValidateURL(req.SourceURL); err != nil {
		WriteError(w, http.StatusBadRequest, "invalid_url", err.Error())
		return
	}
	if err := download.ValidateDestination(req.Destination); err != nil {
		WriteError(w, http.StatusBadRequest, "invalid_destination", err.Error())
		return
	}

	var expected *model.SHA256Digest
	if req.ExpectedSHA256 != nil {
		if err := json.Unmarshal(req.ExpectedSHA256, &expected); err != nil || expected == nil {
			WriteError(w, http.StatusBadRequest, "invalid_sha256", model.ErrInvalidSHA256.Error())
			return
		}
	}
	id := rand.Text()
	if err := h.downloads.EnqueueWithSHA256(id, req.SourceURL, req.Destination, expected); err != nil {
		if errors.Is(err, manager.ErrQueueFull) {
			WriteError(w, http.StatusServiceUnavailable, "queue_full", "Download queue is full")
			return
		}
		WriteError(w, http.StatusInternalServerError, "download_create_failed", "Could not create download")
		return
	}
	job, found := h.downloads.Get(id)
	if !found {
		WriteError(w, http.StatusInternalServerError, "download_create_failed", "Could not load the created download")
		return
	}
	w.Header().Set("Location", r.URL.Path+"/"+id)
	w.Header().Set("Access-Control-Expose-Headers", "Location")
	writeJSON(w, http.StatusCreated, newDownloadResponse(job))
}

func writeCreateDownloadDecodeError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		WriteError(w, http.StatusRequestEntityTooLarge, "request_body_too_large",
			fmt.Sprintf("Request body exceeds %d KiB", maxCreateBodyKiB))
		return
	}
	WriteError(w, http.StatusBadRequest, "invalid_json", "Expected one JSON object with source_url and destination")
}
