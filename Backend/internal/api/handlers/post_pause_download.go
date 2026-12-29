package handlers

import "net/http"

func (h *Handler) PauseDownload(w http.ResponseWriter, r *http.Request) {
	err := h.downloads.Pause(r.PathValue("id"))
	writeActionResult(w, r, err, "pause", "Only a downloading job or a job waiting to retry can be paused")
}
