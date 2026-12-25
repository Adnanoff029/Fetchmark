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
