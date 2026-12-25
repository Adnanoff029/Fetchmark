package model

import (
	"time"
)

type progressSample struct {
	at    time.Time
	bytes int64
}

// ProgressReporter publishes snapshots at a limited rate. Call its methods
// from the goroutine that reports transfer progress.
type ProgressReporter struct {
	state         *DownloadState
	publish       func(ProgressSnapshot)
	lastPublished time.Time
	hasPublished  bool
	samples       []progressSample
}

type ProgressSnapshot struct {
	Download
	BytesPerSecond float64
	SpeedAvailable bool
}

// NewProgressReporter creates a reporter that sends snapshots to publish.
func NewProgressReporter(state *DownloadState, publish func(ProgressSnapshot)) *ProgressReporter {
	return &ProgressReporter{state: state, publish: publish, samples: []progressSample{}}
}

func (r *ProgressReporter) MaybePublish(now time.Time) {
	if r.hasPublished && now.Sub(r.lastPublished) < 250*time.Millisecond {
		return
	}
	r.Flush(now)
}

func (r *ProgressReporter) Flush(now time.Time) {
	r.lastPublished = now
	r.hasPublished = true
	snapshot := r.state.Snapshot()
	bps, isAvailable := r.recordSpeed(now, snapshot.DownloadedBytes)
	progressSnapshot := &ProgressSnapshot{
		Download:       snapshot,
		BytesPerSecond: bps,
		SpeedAvailable: isAvailable,
	}
	r.publish(*progressSnapshot)
}

func (r *ProgressReporter) recordSpeed(now time.Time, downloadedBytes int64) (bytesPerSecond float64, available bool) {
	r.samples = append(r.samples, progressSample{
		at:    now,
		bytes: downloadedBytes,
	})
	cutoff := now.Add(-5 * time.Second)
	first := 0
	for first < len(r.samples) && r.samples[first].at.Before(cutoff) {
		first++
	}
	r.samples = r.samples[first:]

	if len(r.samples) < 2 {
		return 0, false
	}
	newest := r.samples[len(r.samples)-1]
	oldest := r.samples[0]
	elapsed := newest.at.Sub(oldest.at).Seconds()
	if elapsed <= 0 {
		return 0, false
	}
	return float64(newest.bytes-oldest.bytes) / float64(elapsed), true
}
