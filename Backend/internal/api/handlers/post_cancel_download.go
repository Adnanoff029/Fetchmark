package handlers

import "net/http"

func (h *Handler) CancelDownload(w http.ResponseWriter, r *http.Request) {
	err := h.downloads.Cancel(r.PathValue("id"))
	writeActionResult(w, r, err, "cancel", "The download cannot be canceled in its current state")
}
