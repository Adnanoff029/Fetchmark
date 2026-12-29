package model

import (
	"slices"
	"testing"
)

func TestCanTransitionTo(t *testing.T) {
	tests := []struct {
		from    Status
		allowed []Status
	}{
		{from: StatusQueued, allowed: []Status{StatusDownloading, StatusCanceled}},
		{from: StatusDownloading, allowed: []Status{
			StatusCompleted, StatusPausing, StatusRetryWait, StatusFailed, StatusCanceled,
		}},
		{from: StatusPausing, allowed: []Status{StatusPaused, StatusCanceled, StatusCompleted, StatusFailed}},
		{from: StatusPaused, allowed: []Status{StatusQueued, StatusCanceled}},
		{from: StatusRetryWait, allowed: []Status{StatusQueued, StatusPaused, StatusCanceled}},
		{from: StatusFailed, allowed: []Status{StatusQueued, StatusCanceled}},
		{from: StatusCompleted},
		{from: StatusCanceled},
		{from: Status("unknown")},
		{from: Status("")},
	}

	for _, test := range tests {
		for _, destination := range tests {
			to := destination.from
			want := slices.Contains(test.allowed, to)
			if got := test.from.CanTransitionTo(to); got != want {
				t.Errorf("%q.CanTransitionTo(%q) = %t, want %t", test.from, to, got, want)
			}
		}
	}
}
