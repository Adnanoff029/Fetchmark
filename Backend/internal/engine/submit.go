package engine

import (
	"crypto/rand"

	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
)

type Submission struct {
	// ID is optional. A caller retrying a submission can reuse a stable ID.
	ID             string
	SourceURL      string
	Destination    string
	AutoName       bool
	ExpectedSHA256 *string
}

type ValidationError struct {
	Code string
	Err  error
}

func (e *ValidationError) Error() string { return e.Err.Error() }

type Enqueuer interface {
	EnqueueDownload(job model.Download) error
}

// Submit applies the same validation and ID generation for desktop and HTTP clients.
func Submit(jobs Enqueuer, req Submission) (string, error) {
	if err := download.ValidateURL(req.SourceURL); err != nil {
		return "", &ValidationError{"invalid_url", err}
	}
	if err := download.ValidateDestination(req.Destination); err != nil {
		return "", &ValidationError{"invalid_destination", err}
	}
	var digest *model.SHA256Digest
	if req.ExpectedSHA256 != nil {
		digest = new(model.SHA256Digest)
		if err := digest.UnmarshalText([]byte(*req.ExpectedSHA256)); err != nil {
			return "", &ValidationError{"invalid_sha256", err}
		}
	}
	id := req.ID
	if id == "" {
		id = rand.Text()
	}
	return id, jobs.EnqueueDownload(model.Download{
		ID: id, SourceURL: req.SourceURL, Destination: req.Destination,
		ExpectedSHA256: digest, AutoName: req.AutoName,
	})
}
