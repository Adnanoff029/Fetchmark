package download

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"syscall"
	"testing"
)

func TestIsRetryable(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "idle timeout",
			err: failure(KindTimeout, "read body",
				errors.Join(ErrTransferIdleTimeout, context.Canceled)),
			want: true,
		},
		{
			name: "caller canceled",
			err:  failure(KindCanceled, "download", context.Canceled),
			want: false,
		},
		{
			name: "caller deadline",
			err:  failure(KindTimeout, "download", context.DeadlineExceeded),
			want: false,
		},
		{
			name: "connection reset",
			err:  failure(KindNetwork, "send request", syscall.ECONNRESET),
			want: true,
		},
		{
			name: "temporary DNS failure",
			err:  failure(KindNetwork, "send request", &net.DNSError{IsTemporary: true}),
			want: true,
		},
		{
			name: "hostname not found",
			err:  failure(KindNetwork, "send request", &net.DNSError{IsNotFound: true}),
			want: false,
		},
		{
			name: "request timeout",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusRequestTimeout}),
			want: true,
		},
		{
			name: "too many requests",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusTooManyRequests}),
			want: true,
		},
		{
			name: "internal server error",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusInternalServerError}),
			want: true,
		},
		{
			name: "bad gateway",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusBadGateway}),
			want: true,
		},
		{
			name: "service unavailable",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusServiceUnavailable}),
			want: true,
		},
		{
			name: "gateway timeout",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusGatewayTimeout}),
			want: true,
		},
		{
			name: "unauthorized",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusUnauthorized}),
			want: false,
		},
		{
			name: "forbidden",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusForbidden}),
			want: false,
		},
		{
			name: "file not found",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusNotFound}),
			want: false,
		},
		{
			name: "not implemented",
			err: failure(KindHTTP, "check response",
				&HTTPStatusError{StatusCode: http.StatusNotImplemented}),
			want: false,
		},
		{
			name: "permission denied",
			err:  failure(KindFilesystem, "write file", os.ErrPermission),
			want: false,
		},
		{
			name: "disk full",
			err:  failure(KindFilesystem, "write file", syscall.ENOSPC),
			want: false,
		},
		{
			name: "disk full during idle timeout",
			err: failure(KindTimeout, "download stopped",
				errors.Join(ErrTransferIdleTimeout, context.Canceled, syscall.ENOSPC)),
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsRetryable(tt.err); got != tt.want {
				t.Errorf("IsRetryable(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}
