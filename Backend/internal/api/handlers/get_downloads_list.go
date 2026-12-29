package handlers

import (
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/Adnanoff029/Downloader/internal/model"
)

func (h *Handler) GetDownloadsList(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		WriteError(w, http.StatusBadRequest, "invalid_query", "Malformed query string")
		return
	}

	status := model.Status(query.Get("status"))
	if len(query["status"]) > 1 || (status != "" && !status.Valid()) {
		WriteError(w, http.StatusBadRequest, "invalid_status", "Expected a single download status")
		return
	}
	limit, err := listParameter(query, "limit", defaultListLimit)
	if err != nil || limit < 1 || limit > maxListLimit {
		WriteError(w, http.StatusBadRequest, "invalid_limit",
			fmt.Sprintf("Limit must be an integer from 1 to %d", maxListLimit))
		return
	}
	offset, err := listParameter(query, "offset", 0)
	if err != nil || offset < 0 {
		WriteError(w, http.StatusBadRequest, "invalid_offset", "Offset must be a non-negative integer")
		return
	}

	jobs := h.downloads.List()
	response := make([]DownloadResponse, 0, min(limit, len(jobs)))
	for _, job := range jobs {
		if status != "" && job.Status != status {
			continue
		}
		if offset > 0 {
			offset--
			continue
		}
		response = append(response, newDownloadResponse(job))
		if len(response) == limit {
			break
		}
	}
	writeJSON(w, http.StatusOK, response)
}

func listParameter(query url.Values, name string, fallback int) (int, error) {
	values := query[name]
	if len(values) == 0 {
		return fallback, nil
	}
	if len(values) > 1 {
		return 0, strconv.ErrSyntax
	}
	return strconv.Atoi(values[0])
}
