package handlers

import (
	"errors"
	"net/http"

	"github.com/Adnanoff029/Downloader/internal/manager"
)

func (h *Handler) DeleteDownload(w http.ResponseWriter, r *http.Request) {
	err := h.downloads.Delete(r.PathValue("id"))
	switch {
	case err == nil:
		w.WriteHeader(http.StatusNoContent)
	case errors.Is(err, manager.ErrDownloadNotFound):
		WriteError(w, http.StatusNotFound, "download_not_found", "Download not found")
	case errors.Is(err, manager.ErrInvalidState):
		WriteError(w, http.StatusConflict, "invalid_state", "Only finished downloads without an active worker or pending publication can be deleted")
	default:
		WriteError(w, http.StatusInternalServerError, "download_delete_failed", "Could not remove the download record")
	}
}
