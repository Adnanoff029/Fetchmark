package manager

import (
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
	"github.com/Adnanoff029/Downloader/internal/model"
	"github.com/Adnanoff029/Downloader/internal/store"
)

// ConfigureRetries sets the policy for subsequent failures.
func (m *Manager) ConfigureRetries(policy config.RetryPolicy) error {
	if err := policy.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retryPolicy = policy
	return nil
}

func retryDelay(err error, retryNumber int, policy config.RetryPolicy, now time.Time) time.Duration {
	delay := retryJitter(retryBackoff(retryNumber, policy.InitialDelay, policy.MaxDelay))
	var status *download.HTTPStatusError
	if errors.As(err, &status) {
		if after, valid := parseRetryAfter(status.RetryAfter, now, policy.MaxDelay); valid {
			return max(delay, after)
		}
	}
	return delay
}

// Restore timers only once scheduling starts, after the listener has bound.
func (m *Manager) restoreRetriesLocked() error {
	for len(m.restoredRetries) > 0 {
		id := m.restoredRetries[0]
		state := m.registry[id]
		if state != nil {
			job := state.Snapshot()
			if job.Status == model.StatusRetryWait {
				if job.RetryCount > m.retryPolicy.MaxRetries {
					if err := m.pauseWaitingJobLocked(state, job); err != nil {
						return err
					}
				} else {
					m.armRetryLocked(job)
				}
			}
		}
		m.restoredRetries = m.restoredRetries[1:]
	}
	return nil
}

// armRetryLocked schedules a FIFO requeue without occupying an active slot.
// The timer callback or a successful Stop owns the matching wg.Done.
func (m *Manager) armRetryLocked(job model.Download) {
	delay := min(time.Until(job.RetryAt), m.retryPolicy.MaxDelay)
	m.wg.Add(1)
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		defer m.wg.Done()
		m.lifecycleMu.Lock()
		m.mu.Lock()
		// A stopped timer may already have a callback waiting for the locks.
		if m.retryTimers[job.ID] != timer {
			m.mu.Unlock()
			m.lifecycleMu.Unlock()
			return
		}
		delete(m.retryTimers, job.ID)
		m.readyRetries = append(m.readyRetries, job.ID)
		m.admitReadyRetriesLocked()
		m.mu.Unlock()
		m.lifecycleMu.Unlock()
		m.startAvailable()
	})
	m.retryTimers[job.ID] = timer
}

// Admit expired retries in order as claims and cancellations free FIFO slots.
func (m *Manager) admitReadyRetriesLocked() {
	for len(m.readyRetries) > 0 && len(m.queue) < m.maxQueued {
		id := m.readyRetries[0]
		m.readyRetries = m.readyRetries[1:]
		if err := m.requeueLocked(id, model.StatusRetryWait); err != nil {
			if !store.WasReplaced(err) {
				pauseRetry(m.registry[id])
				m.publishStatus(id, model.StatusPaused)
			}
			slog.Error("could not requeue retry", "download", id, "error", err)
		}
	}
}

func (m *Manager) stopRetryLocked(id string) {
	if index := slices.Index(m.readyRetries, id); index >= 0 {
		m.readyRetries = slices.Delete(m.readyRetries, index, index+1)
	}
	if timer := m.retryTimers[id]; timer != nil {
		delete(m.retryTimers, id)
		if timer.Stop() {
			m.wg.Done()
		}
	}
}

func (m *Manager) pauseWaitingJobLocked(state *model.DownloadState, job model.Download) error {
	if err := pauseRetry(state); err != nil {
		return err
	}
	err := m.saveLocked()
	if err != nil && !store.WasReplaced(err) {
		m.registry[job.ID] = model.NewDownloadState(job)
		return err
	}
	m.stopRetryLocked(job.ID)
	m.publishStatus(job.ID, model.StatusPaused)
	return err
}

func pauseRetry(state *model.DownloadState) error {
	var checkpoint model.ResumeCheckpoint
	if saved := state.Snapshot().Checkpoint; saved != nil {
		checkpoint = *saved
	}
	return state.MarkPaused(checkpoint)
}

// retryBackoff assumes retryNumber starts at 1 and 0 < initialDelay <= maxDelay.
func retryBackoff(retryNumber int, initialDelay, maxDelay time.Duration) time.Duration {
	delay := initialDelay
	for attempt := 1; attempt < retryNumber; attempt++ {
		// Check before doubling to avoid overflowing time.Duration.
		if delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return delay
}

// retryJitter picks a delay between half the backoff and the full backoff, inclusive.
func retryJitter(backoff time.Duration) time.Duration {
	if backoff <= 0 {
		return 0
	}
	// Round the lower bound up for an odd number of nanoseconds.
	minDelay := backoff - backoff/2
	return minDelay + rand.N(backoff-minDelay+1)
}

// parseRetryAfter returns a capped delay and reports whether the header was valid.
// A valid zero delay is distinct from a missing or malformed header.
func parseRetryAfter(value string, now time.Time, maxDelay time.Duration) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}

	if strings.TrimLeft(value, "0123456789") == "" {
		seconds, err := strconv.ParseUint(value, 10, 64)
		// Check the cap before converting seconds to nanoseconds. An all-digit
		// value that overflows uint64 also exceeds any time.Duration cap.
		if err != nil || seconds > uint64(maxDelay/time.Second) {
			return maxDelay, true
		}
		return time.Duration(seconds) * time.Second, true
	}

	retryAt, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	return min(max(retryAt.Sub(now), 0), maxDelay), true
}
