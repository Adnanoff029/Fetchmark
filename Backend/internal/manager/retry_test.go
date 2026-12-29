package manager

import (
	"math"
	"testing"
	"time"
)

func TestRetryBackoff(t *testing.T) {
	tests := []struct {
		name         string
		retryNumber  int
		initialDelay time.Duration
		maxDelay     time.Duration
		want         time.Duration
	}{
		{"first retry", 1, time.Second, 30 * time.Second, time.Second},
		{"second retry", 2, time.Second, 30 * time.Second, 2 * time.Second},
		{"fifth retry", 5, time.Second, 30 * time.Second, 16 * time.Second},
		{"cap", 6, time.Second, 30 * time.Second, 30 * time.Second},
		{"after cap", 100, time.Second, 30 * time.Second, 30 * time.Second},
		{"custom delays", 3, 250 * time.Millisecond, time.Second, time.Second},
		{"custom cap", 3, 250 * time.Millisecond, 750 * time.Millisecond, 750 * time.Millisecond},
		{"overflow", 2, 1 << 62, math.MaxInt64, math.MaxInt64},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := retryBackoff(tt.retryNumber, tt.initialDelay, tt.maxDelay)
			if got != tt.want {
				t.Errorf("retryBackoff(%d, %v, %v) = %v, want %v", tt.retryNumber, tt.initialDelay, tt.maxDelay, got, tt.want)
			}
		})
	}
}
