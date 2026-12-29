package manager

import "github.com/Adnanoff029/Downloader/internal/model"

type EventKind string

const (
	EventProgress EventKind = "progress"
	EventStatus   EventKind = "status"
	EventDeleted  EventKind = "deleted"
)

type Event struct {
	Kind       EventKind
	DownloadID string
	Status     model.Status
	Progress   *model.ProgressSnapshot
}

func (m *Manager) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 32)
	m.eventsMu.Lock()
	if m.subscriptionsClosed {
		close(ch)
	} else {
		m.subscribers[ch] = struct{}{}
	}
	m.eventsMu.Unlock()

	unsubscribe := func() {
		m.eventsMu.Lock()
		defer m.eventsMu.Unlock()

		if _, registered := m.subscribers[ch]; registered {
			delete(m.subscribers, ch)
			close(ch)
		}
	}
	return ch, unsubscribe
}

// CloseSubscriptions ends event streams before the HTTP server drains requests.
func (m *Manager) CloseSubscriptions() {
	m.eventsMu.Lock()
	defer m.eventsMu.Unlock()
	m.subscriptionsClosed = true
	for ch := range m.subscribers {
		delete(m.subscribers, ch)
		close(ch)
	}
}

func (m *Manager) Publish(event Event) {
	if event.Progress != nil {
		progress := *event.Progress
		progress.SourceURL = ""
		progress.Checkpoint = nil
		event.Progress = &progress
	}
	m.eventsMu.Lock()
	defer m.eventsMu.Unlock()

	for ch := range m.subscribers {
		select {
		case ch <- event:
		default:
			delete(m.subscribers, ch)
			close(ch)
		}
	}
}

func (m *Manager) publishStatus(id string, status model.Status) {
	m.Publish(Event{
		Kind:       EventStatus,
		DownloadID: id,
		Status:     status,
	})
}

func (m *Manager) publishProgress(id string, snapshot *model.ProgressSnapshot) {
	m.Publish(Event{
		Kind:       EventProgress,
		DownloadID: id,
		Progress:   snapshot,
	})
}
