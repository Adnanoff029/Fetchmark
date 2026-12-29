package download

import (
	"errors"
	"net"
	"net/http"
	"syscall"
)

// IsRetryable reports whether a transfer failure qualifies for automatic retry.
func IsRetryable(err error) bool {
	var transferErr *Error
	if !errors.As(err, &transferErr) {
		return false
	}

	switch transferErr.Kind {
	case KindTimeout:
		// An idle timeout also wraps context.Canceled because it stops the child request.
		return errors.Is(transferErr, ErrTransferIdleTimeout)
	case KindHTTP:
		var status *HTTPStatusError
		if !errors.As(transferErr, &status) {
			return false
		}
		switch status.StatusCode {
		case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		default:
			return false
		}
	case KindNetwork:
		if errors.Is(transferErr, syscall.ECONNRESET) {
			return true
		}
		var dnsErr *net.DNSError
		return errors.As(transferErr, &dnsErr) && dnsErr.IsTemporary
	default:
		return false
	}
}
