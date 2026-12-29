package manager

import "time"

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
