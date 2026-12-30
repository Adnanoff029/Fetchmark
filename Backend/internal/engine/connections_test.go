package engine

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
	"github.com/Adnanoff029/Downloader/internal/download"
)

type redirectResponse string

func (target redirectResponse) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		Request: req, StatusCode: http.StatusFound, Body: http.NoBody,
		Header: http.Header{"Location": {string(target)}},
	}, nil
}

func TestDownloadClientPublicOnly(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("public-only mode reached the loopback server")
	}))
	defer origin.Close()
	cfg, err := config.Load([]string{"-allow-private-network=false"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient(cfg)
	defer client.CloseIdleConnections()
	transport := client.Transport.(*http.Transport)
	if transport.Proxy != nil {
		t.Fatal("public-only mode must resolve the destination directly")
	}
	// Simulate a public HTTPS response without using an external network.
	transport.RegisterProtocol("https", redirectResponse(origin.URL))
	for _, source := range []string{
		origin.URL,
		strings.Replace(origin.URL, "127.0.0.1", "localhost", 1),
		"https://example.com/redirect",
	} {
		dir := t.TempDir()
		err := download.Download(t.Context(), client, source, dir, "file", time.Second)
		var transferErr *download.Error
		if !errors.Is(err, download.ErrNonPublicAddress) || !errors.As(err, &transferErr) ||
			transferErr.Kind != download.KindValidation || download.IsRetryable(err) {
			t.Fatalf("download %s: expected non-retryable address rejection, got %v", source, err)
		}
		if _, err := os.Stat(filepath.Join(dir, "file")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected destination after rejection: %v", err)
		}
	}
}

func TestDownloadClientLimitsConnectionsPerHost(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/third" {
			return
		}
		// Keep the connection busy after the client receives the headers.
		w.Header().Set("Content-Length", "1")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer origin.Close()

	cfg, err := config.Load(nil, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	client := NewClient(cfg)
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	holdConnection := func() *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	first := holdConnection()
	defer first.Body.Close()
	second := holdConnection()
	defer second.Body.Close()

	requested := make(chan struct{})
	trace := &httptrace.ClientTrace{GetConn: func(string) { close(requested) }}
	third, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, origin.URL+"/third", nil)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		resp, err := client.Do(third)
		if err == nil {
			err = resp.Body.Close()
		}
		result <- err
	}()
	select {
	case <-requested:
	case <-ctx.Done():
		t.Fatal("third request never asked for a connection")
	}
	select {
	case err := <-result:
		t.Fatalf("third request finished while both connections were in use: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err := first.Body.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("third request did not finish after a connection was released")
	}
}

func TestDownloadClientLimitsConnectionsAcrossHosts(t *testing.T) {
	for _, protocol := range []string{"HTTP/1.1", "HTTP/2.0"} {
		t.Run(protocol, func(t *testing.T) {
			release := make(chan struct{})
			first := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "1")
				w.(http.Flusher).Flush()
				select {
				case <-release:
					_, _ = io.WriteString(w, "x")
				case <-r.Context().Done():
				}
			}))
			first.EnableHTTP2 = protocol == "HTTP/2.0"
			if first.EnableHTTP2 {
				first.StartTLS()
			} else {
				first.Start()
			}
			defer first.Close()
			arrived := make(chan struct{}, 1)
			second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrived <- struct{}{}
			}))
			defer second.Close()

			cfg, err := config.Load([]string{"-max-conns", "1"}, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			client := NewClient(cfg)
			defer client.CloseIdleConnections()
			if first.EnableHTTP2 {
				client.Transport.(*http.Transport).TLSClientConfig = first.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, first.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.Proto != protocol {
				t.Fatalf("protocol = %s, want %s", resp.Proto, protocol)
			}

			requested := make(chan struct{})
			trace := &httptrace.ClientTrace{GetConn: func(string) { close(requested) }}
			req, err = http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), http.MethodGet, second.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				resp, err := client.Do(req)
				if err == nil {
					err = resp.Body.Close()
				}
				result <- err
			}()
			awaitSignal(t, requested)
			select {
			case <-arrived:
				t.Fatal("second host received a request while the first connection was busy")
			case err := <-result:
				t.Fatalf("second request ended before the slot was released: %v", err)
			case <-time.After(50 * time.Millisecond):
			}
			close(release)
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				t.Fatal(err)
			}
			if err := resp.Body.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-result:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("idle connection blocked the second host")
			}
		})
	}
}

func TestConnectionLimitReleasesSlots(t *testing.T) {
	dialErr := errors.New("dial failed")
	d := &limitedDialer{
		slots:     make(chan struct{}, 1),
		transport: &http.Transport{},
		dial: func(ctx context.Context, network, address string) (net.Conn, error) {
			if address == "fail" {
				return nil, dialErr
			}
			conn, peer := net.Pipe()
			t.Cleanup(func() { peer.Close() })
			return conn, nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := d.dialContext(ctx, "tcp", "fail"); !errors.Is(err, dialErr) {
		t.Fatalf("failed dial returned %v", err)
	}
	conn, err := d.dialContext(ctx, "tcp", "first")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waiting, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, err := d.dialContext(waiting, "tcp", "second"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting dial returned %v, want deadline exceeded", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := d.dialContext(ctx, "tcp", "second")
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if err := conn.Close(); err != nil || len(d.slots) != 1 {
		t.Fatalf("duplicate close released another connection's slot, error = %v", err)
	}
}

func awaitSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server lifecycle event")
	}
}
