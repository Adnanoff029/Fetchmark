package model

import (
	"slices"
	"testing"
	"time"
)

func TestProgressReporterThrottlesAndFlushes(t *testing.T) {
	state := NewDownloadState(Download{})
	var published []int64
	reporter := ProgressReporter{
		state: state,
		publish: func(snapshot ProgressSnapshot) {
			published = append(published, snapshot.DownloadedBytes)
		},
	}

	var start time.Time
	reporter.MaybePublish(start)

	state.UpdateProgress(10, nil)
	reporter.MaybePublish(start.Add(100 * time.Millisecond))

	state.UpdateProgress(25, nil)
	reporter.MaybePublish(start.Add(250 * time.Millisecond))

	state.UpdateProgress(30, nil)
	reporter.Flush(start.Add(300 * time.Millisecond))

	if want := []int64{0, 25, 30}; !slices.Equal(published, want) {
		t.Errorf("published byte counts = %v, want %v", published, want)
	}
}

func TestProgressReporterPercentage(t *testing.T) {
	total := int64(1000)
	empty := int64(0)
	tests := []struct {
		name       string
		downloaded int64
		total      *int64
		percent    float64
		available  bool
	}{
		{name: "unknown total"},
		{name: "empty file", total: &empty},
		{name: "known total", downloaded: 250, total: &total, percent: 25, available: true},
		{name: "all bytes written", downloaded: 1000, total: &total, percent: 100, available: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := NewDownloadState(Download{DownloadedBytes: test.downloaded, TotalBytes: test.total})
			reporter := NewProgressReporter(state, func(snapshot ProgressSnapshot) {
				if snapshot.PercentCompleted != test.percent || snapshot.PercentAvailable != test.available {
					t.Errorf("percentage = %g (available: %t), want %g (available: %t)",
						snapshot.PercentCompleted, snapshot.PercentAvailable, test.percent, test.available)
				}
			})
			reporter.Flush(time.Time{})
		})
	}
}

func TestProgressReporterETA(t *testing.T) {
	total := int64(6000)
	empty := int64(0)
	tests := []struct {
		name           string
		total          *int64
		downloaded     int64
		elapsed        time.Duration
		speed          float64
		speedAvailable bool
		eta            float64
		etaAvailable   bool
	}{
		{name: "halfway", total: &total, downloaded: 3000, elapsed: 2 * time.Second, speed: 1500, speedAvailable: true, eta: 2, etaAvailable: true},
		{name: "all bytes written", total: &total, downloaded: 6000, elapsed: 2 * time.Second, speed: 3000, speedAvailable: true, etaAvailable: true},
		{name: "unknown total", downloaded: 3000, elapsed: 2 * time.Second, speed: 1500, speedAvailable: true},
		{name: "empty file", total: &empty, elapsed: 2 * time.Second, speedAvailable: true},
		{name: "zero speed", total: &total, elapsed: 2 * time.Second, speedAvailable: true},
		{name: "same timestamp", total: &total, downloaded: 3000},
		{name: "expired first sample", total: &total, downloaded: 3000, elapsed: 6 * time.Second},
		{name: "past total", total: &total, downloaded: 8000, elapsed: 2 * time.Second, speed: 4000, speedAvailable: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := NewDownloadState(Download{TotalBytes: test.total})
			var snapshot ProgressSnapshot
			reporter := NewProgressReporter(state, func(update ProgressSnapshot) {
				snapshot = update
			})
			var start time.Time
			reporter.Flush(start)
			if snapshot.SpeedAvailable || snapshot.ETAAvailable {
				t.Error("expected the first snapshot to have no speed or ETA")
			}

			state.UpdateProgress(test.downloaded, test.total)
			reporter.Flush(start.Add(test.elapsed))
			if snapshot.BytesPerSecond != test.speed || snapshot.SpeedAvailable != test.speedAvailable {
				t.Errorf("speed = %g (available: %t), want %g (available: %t)",
					snapshot.BytesPerSecond, snapshot.SpeedAvailable, test.speed, test.speedAvailable)
			}
			if snapshot.ETASeconds != test.eta || snapshot.ETAAvailable != test.etaAvailable {
				t.Errorf("ETA = %g (available: %t), want %g (available: %t)",
					snapshot.ETASeconds, snapshot.ETAAvailable, test.eta, test.etaAvailable)
			}
		})
	}
}
