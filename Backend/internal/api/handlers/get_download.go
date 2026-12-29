package handlers

import "net/http"

func (h *Handler) GetDownload(w http.ResponseWriter, r *http.Request) {
	job, found := h.downloads.Get(r.PathValue("id"))
	if !found {
		WriteError(w, http.StatusNotFound, "download_not_found", "Download not found")
		return
	}
	writeJSON(w, http.StatusOK, newDownloadResponse(job))
}
