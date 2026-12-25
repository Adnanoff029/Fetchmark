package model

import (
	"sync"
	"testing"
)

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
