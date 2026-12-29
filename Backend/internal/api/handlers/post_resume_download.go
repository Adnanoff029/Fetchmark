package handlers

import "net/http"

func (h *Handler) ResumeDownload(w http.ResponseWriter, r *http.Request) {
	err := h.downloads.Resume(r.PathValue("id"))
	writeActionResult(w, r, err, "resume", "Only a paused job with no active worker can be resumed")
}
