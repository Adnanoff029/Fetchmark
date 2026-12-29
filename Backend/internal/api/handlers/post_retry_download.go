package handlers

import "net/http"

func (h *Handler) RetryDownload(w http.ResponseWriter, r *http.Request) {
	err := h.downloads.Retry(r.PathValue("id"))
	writeActionResult(w, r, err, "retry", "Only a failed job without a pending publication can be retried")
}
