package store

import (
	"time"

	"github.com/Adnanoff029/Downloader/internal/model"
)

// SnapshotVersion is the version written by this backend.
const SnapshotVersion = 1

// SnapshotFilename is the persistent manager's snapshot filename.
const SnapshotFilename = "jobs.json"

// Snapshot is the on-disk representation of the download manager's job registry.
type Snapshot struct {
	Version int         `json:"version"`
	Jobs    []JobRecord `json:"jobs"`
	// Queue lists queued job IDs in the order they will be claimed.
	Queue []string `json:"queue"`
}

// JobRecord stores the information needed to restore a download.
type JobRecord struct {
	ID                 string              `json:"id"`
	SourceURL          string              `json:"source_url"`
	Destination        string              `json:"destination"`
	AutoName           bool                `json:"auto_name,omitempty"`
	ExpectedSHA256     *model.SHA256Digest `json:"expected_sha256,omitempty"`
	Status             model.Status        `json:"status"`
	CreatedAt          time.Time           `json:"created_at"`
	UpdatedAt          time.Time           `json:"updated_at"`
	RetryCount         int                 `json:"retry_count,omitempty"`
	RetryAt            time.Time           `json:"retry_at,omitzero"`
	Checkpoint         *CheckpointRecord   `json:"checkpoint,omitempty"`
	PendingPublication *PublicationRecord  `json:"pending_publication,omitempty"`
}

// PublicationRecord identifies a verified partial that can be published after restart.
type PublicationRecord struct {
	PartialPath string `json:"partial_path"`
	Size        int64  `json:"size"`
}

// CheckpointRecord describes a saved resume point. Its zero value represents
// a pause before a partial file exists.
type CheckpointRecord struct {
	PartialPath   string `json:"partial_path"`
	WrittenBytes  int64  `json:"written_bytes"`
	TotalBytes    int64  `json:"total_bytes"`
	TotalKnown    bool   `json:"total_known"`
	IfRange       string `json:"if_range"`
	ResponseURL   string `json:"response_url"`
	RangeCount    uint8  `json:"range_count,omitempty"`
	CompletedMask uint16 `json:"completed_mask,omitempty"`
}
