package manager

import (
	"slices"
	"testing"
	"testing/synctest"

	"github.com/Adnanoff029/Downloader/internal/model"
)

type transferExpectation struct {
	id     string
	status model.Status
	bytes  int64
}

func checkTransferEvents(t *testing.T, events <-chan Event, expected ...transferExpectation) {
	t.Helper()
	byID := make(map[string][]Event)
	for len(events) > 0 {
		event := <-events
		byID[event.DownloadID] = append(byID[event.DownloadID], event)
	}
	for _, want := range expected {
		var statuses []model.Status
		var progress *model.ProgressSnapshot
		for _, event := range byID[want.id] {
			switch event.Kind {
			case EventProgress:
				progress = event.Progress
			case EventStatus:
				statuses = append(statuses, event.Status)
				if event.Status == want.status && (progress == nil || progress.DownloadedBytes != want.bytes) {
					t.Fatalf("%q: last progress = %+v, want %d bytes before %q", want.id, progress, want.bytes, want.status)
				}
			default:
				t.Fatalf("unexpected transfer event: %+v", event)
			}
		}
		wantStatuses := []model.Status{model.StatusQueued, model.StatusDownloading}
		if want.status == model.StatusPaused {
			wantStatuses = append(wantStatuses, model.StatusPausing)
		}
		wantStatuses = append(wantStatuses, want.status)
		if !slices.Equal(statuses, wantStatuses) {
			t.Fatalf("%q: statuses = %v, want %v", want.id, statuses, wantStatuses)
		}
	}
}

func TestCloseSubscriptionsEndsCurrentAndLateStreams(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	current, unsubscribe := m.Subscribe()
	m.CloseSubscriptions()
	late, stopLate := m.Subscribe()
	for _, ch := range []<-chan Event{current, late} {
		select {
		case _, open := <-ch:
			if open {
				t.Fatal("subscription remains open after shutdown")
			}
		default:
			t.Fatal("subscription was not closed")
		}
	}
	unsubscribe()
	stopLate()
	m.Shutdown()
}

func TestProgressEventsOmitRequestDetails(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	defer m.Shutdown()
	events, unsubscribe := m.Subscribe()
	defer unsubscribe()
	progress := &model.ProgressSnapshot{Download: model.Download{
		SourceURL:       "https://example.com/file?token=private",
		Checkpoint:      &model.ResumeCheckpoint{ResponseURL: "https://example.com/redirect?key=private"},
		DownloadedBytes: 10,
	}}
	m.publishProgress("job", progress)
	got := (<-events).Progress
	if got == nil || got.SourceURL != "" || got.Checkpoint != nil || got.DownloadedBytes != 10 {
		t.Fatal("progress event exposed request details or lost the byte count")
	}
	if progress.SourceURL == "" || progress.Checkpoint == nil {
		t.Fatal("publishing changed the source snapshot")
	}
}

func TestSubscribeDeliversToEachSubscriber(t *testing.T) {
	m := NewManager(1, nil, "", 0)
	first, unsubscribe := m.Subscribe()
	second, stopSecond := m.Subscribe()
	defer stopSecond()

	event := Event{Kind: EventStatus, DownloadID: "job", Status: model.StatusCompleted}
	m.Publish(event)
	for _, ch := range []<-chan Event{first, second} {
		select {
		case got := <-ch:
			if got != event {
				t.Fatalf("received %+v, want %+v", got, event)
			}
		default:
			t.Fatal("subscriber missed the event")
		}
	}

	unsubscribe()
	unsubscribe()
	select {
	case _, open := <-first:
		if open {
			t.Fatal("unsubscribed channel still open")
		}
	default:
		t.Fatal("unsubscribe did not close the channel")
	}
}

func TestPublishDisconnectsOnlyFullSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := NewManager(1, nil, "", 0)
		slow, stopSlow := m.Subscribe()
		fast, stopFast := m.Subscribe()
		defer stopFast()

		event := Event{Kind: EventStatus, DownloadID: "job", Status: model.StatusDownloading}
		for i := 0; i <= cap(slow); i++ {
			m.Publish(event)
			if got, open := <-fast; !open || got != event {
				t.Fatalf("fast subscriber missed event %d", i)
			}
		}
		for range cap(slow) {
			if got, open := <-slow; !open || got != event {
				t.Fatal("slow subscriber lost a buffered event")
			}
		}
		if _, open := <-slow; open {
			t.Fatal("full subscriber should have been disconnected")
		}
		stopSlow()
	})
}
