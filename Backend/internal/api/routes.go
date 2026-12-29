package api

import (
	"net/http"

	"github.com/Adnanoff029/Downloader/internal/api/handlers"
)

// NewHandler registers the health check and the authenticated download API.
func NewHandler(downloads handlers.DownloadJobs, token, frontendOrigin string) http.Handler {
	healthPath := "/healthz"
	apiPrefix := "/api/v1/"
	eventsPath := apiPrefix + "events"
	downloadsPath := apiPrefix + "downloads"
	downloadByIDPath := downloadsPath + "/{id}"
	pauseDownloadByIDPath := downloadByIDPath + "/pause"
	resumeDownloadByIDPath := downloadByIDPath + "/resume"
	cancelDownloadByIDPath := downloadByIDPath + "/cancel"
	retryDownloadByIDPath := downloadByIDPath + "/retry"

	mux := http.NewServeMux()
	mux.HandleFunc("GET "+healthPath, handlers.Health)

	h := handlers.New(downloads)
	apiRoutes := http.NewServeMux()
	apiRoutes.HandleFunc("GET "+downloadByIDPath, h.GetDownload)
	apiRoutes.HandleFunc("GET "+downloadsPath, h.GetDownloadsList)
	apiRoutes.HandleFunc("GET "+eventsPath, h.GetEvents)
	apiRoutes.HandleFunc("POST "+downloadsPath, h.CreateDownload)
	apiRoutes.HandleFunc("POST "+pauseDownloadByIDPath, h.PauseDownload)
	apiRoutes.HandleFunc("POST "+resumeDownloadByIDPath, h.ResumeDownload)
	apiRoutes.HandleFunc("POST "+cancelDownloadByIDPath, h.CancelDownload)
	apiRoutes.HandleFunc("POST "+retryDownloadByIDPath, h.RetryDownload)
	apiRoutes.HandleFunc("DELETE "+downloadByIDPath, h.DeleteDownload)

	apiRoutes.HandleFunc("OPTIONS "+downloadsPath, preflight("Authorization, Content-Type", http.MethodGet, http.MethodHead, http.MethodPost))
	apiRoutes.HandleFunc("OPTIONS "+eventsPath, preflight("Authorization", http.MethodGet, http.MethodHead))
	apiRoutes.HandleFunc("OPTIONS "+downloadByIDPath, preflight("Authorization", http.MethodGet, http.MethodHead, http.MethodDelete))
	apiRoutes.HandleFunc("OPTIONS "+pauseDownloadByIDPath, preflight("Authorization", http.MethodPost))
	apiRoutes.HandleFunc("OPTIONS "+resumeDownloadByIDPath, preflight("Authorization", http.MethodPost))
	apiRoutes.HandleFunc("OPTIONS "+cancelDownloadByIDPath, preflight("Authorization", http.MethodPost))
	apiRoutes.HandleFunc("OPTIONS "+retryDownloadByIDPath, preflight("Authorization", http.MethodPost))

	mux.Handle(apiPrefix, protectAPI(apiRoutes, token, frontendOrigin))
	return mux
}
