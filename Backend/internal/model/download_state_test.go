package model

import (
	"sync"
	"testing"
	"time"
)

func TestDownloadStateOwnsExpectedSHA256(t *testing.T) {
	digest := SHA256Digest{1}
	state := NewDownloadState(Download{ExpectedSHA256: &digest})
	digest[0] = 2
	state.Snapshot().ExpectedSHA256[0] = 3
	if got := state.Snapshot().ExpectedSHA256; got == nil || *got != (SHA256Digest{1}) {
		t.Fatalf("checksum changed through another reference: %x", got)
	}
}

func TestDownloadStateRejectedTransitionLeavesRecordUnchanged(t *testing.T) {
	before := Download{ID: "job-1", Status: StatusQueued, UpdatedAt: time.Unix(1, 0)}
	state := NewDownloadState(before)

	if err := state.TransitionTo(StatusCompleted); err == nil {
		t.Fatal("expected queued-to-completed transition to fail")
	}
	if after := state.Snapshot(); after != before {
		t.Errorf("snapshot after rejected transition = %+v, want %+v", after, before)
	}
}

func TestDownloadStateMarkPaused(t *testing.T) {
	before := Download{Status: StatusPausing, UpdatedAt: time.Unix(1, 0)}
	state := NewDownloadState(before)
	if err := state.TransitionTo(StatusPaused); err == nil {
		t.Fatal("expected transition to paused without a checkpoint to fail")
	}
	if after := state.Snapshot(); after != before {
		t.Fatalf("snapshot after rejected transition = %+v, want %+v", after, before)
	}

	checkpoint := ResumeCheckpoint{PartialPath: ".download-test.part", WrittenBytes: 10}
	if err := state.MarkPaused(checkpoint); err != nil {
		t.Fatal(err)
	}
	snapshot := state.Snapshot()
	if snapshot.Status != StatusPaused || snapshot.Checkpoint == nil || *snapshot.Checkpoint != checkpoint {
		t.Fatalf("expected a paused snapshot with checkpoint %+v, got %+v (checkpoint: %+v)", checkpoint, snapshot, snapshot.Checkpoint)
	}
	if !snapshot.UpdatedAt.After(before.UpdatedAt) {
		t.Errorf("UpdatedAt = %v, want a time after %v", snapshot.UpdatedAt, before.UpdatedAt)
	}
}

func TestDownloadStateMarkPausedRejectsDownloading(t *testing.T) {
	before := Download{Status: StatusDownloading, UpdatedAt: time.Unix(1, 0)}
	state := NewDownloadState(before)
	checkpoint := ResumeCheckpoint{PartialPath: ".download-test.part", WrittenBytes: 10}
	if err := state.MarkPaused(checkpoint); err == nil {
		t.Fatal("expected marking a downloading job paused to fail")
	}
	if after := state.Snapshot(); after != before {
		t.Errorf("snapshot after rejected pause = %+v, want %+v", after, before)
	}
}

func TestDownloadStateConcurrentClaims(t *testing.T) {
	updatedAt := time.Unix(1, 0)
	state := NewDownloadState(Download{Status: StatusQueued, UpdatedAt: updatedAt})
	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() {
			<-start
			results <- state.TransitionTo(StatusDownloading)
		}()
	}
	close(start)

	successes := 0
	for range 2 {
		if err := <-results; err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Errorf("successful claims = %d, want 1", successes)
	}
	snapshot := state.Snapshot()
	if snapshot.Status != StatusDownloading {
		t.Errorf("status = %q, want %q", snapshot.Status, StatusDownloading)
	}
	if !snapshot.UpdatedAt.After(updatedAt) {
		t.Errorf("UpdatedAt = %v, want a time after %v", snapshot.UpdatedAt, updatedAt)
	}
}

func TestDownloadStateUpdateProgress(t *testing.T) {
	state := NewDownloadState(Download{})
	if snapshot := state.Snapshot(); snapshot.TotalBytes != nil {
		t.Fatalf("initial total = %d, want unknown", *snapshot.TotalBytes)
	}

	total := int64(100)
	state.UpdateProgress(25, &total)
	total = 200
	snapshot := state.Snapshot()
	if snapshot.DownloadedBytes != 25 || snapshot.TotalBytes == nil || *snapshot.TotalBytes != 100 {
		t.Fatal("expected 25 of 100 bytes after updating progress")
	}
	if snapshot.UpdatedAt.IsZero() {
		t.Error("expected progress update to set UpdatedAt")
	}

	*snapshot.TotalBytes = 300
	if fresh := state.Snapshot(); fresh.TotalBytes == nil || *fresh.TotalBytes != 100 {
		t.Error("changing a snapshot changed the stored total")
	}

	state.UpdateProgress(50, nil)
	if snapshot := state.Snapshot(); snapshot.DownloadedBytes != 50 || snapshot.TotalBytes != nil {
		t.Error("expected 50 downloaded bytes and an unknown total")
	}
}

func TestNewDownloadStateCopiesKnownZeroTotal(t *testing.T) {
	total := int64(0)
	state := NewDownloadState(Download{TotalBytes: &total})
	total = 100

	if snapshot := state.Snapshot(); snapshot.TotalBytes == nil || *snapshot.TotalBytes != 0 {
		t.Fatal("expected a known total of zero after changing the constructor input")
	}
}

func TestDownloadStateConcurrentSnapshots(t *testing.T) {
	const updates = 1000
	total := int64(2)
	state := NewDownloadState(Download{DownloadedBytes: 1, TotalBytes: &total})
	start := make(chan struct{})
	var workers sync.WaitGroup

	workers.Go(func() {
		<-start
		for downloaded := int64(1); downloaded <= updates; downloaded++ {
			total := downloaded * 2
			state.UpdateProgress(downloaded, &total)
		}
	})
	workers.Go(func() {
		<-start
		for range updates {
			snapshot := state.Snapshot()
			if snapshot.TotalBytes == nil || *snapshot.TotalBytes != snapshot.DownloadedBytes*2 {
				t.Errorf("inconsistent snapshot for %d downloaded bytes", snapshot.DownloadedBytes)
				return
			}
		}
	})
	close(start)
	workers.Wait()

	if snapshot := state.Snapshot(); snapshot.DownloadedBytes != updates {
		t.Errorf("final downloaded bytes = %d, want %d", snapshot.DownloadedBytes, updates)
	}
}
