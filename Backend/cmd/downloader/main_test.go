package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/config"
)

func TestServeDrainsActiveRequestOnCancellation(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	started := make(chan struct{})
	release := make(chan struct{})
	shuttingDown := make(chan struct{})
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		_, _ = w.Write([]byte("finished"))
	})}
	defer server.Close()
	server.RegisterOnShutdown(func() { close(shuttingDown) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	result := make(chan error, 1)
	go func() {
		result <- serve(ctx, server, listener, config.Config{ShutdownTimeout: 3 * time.Second}, logger)
	}()
	clientResult := make(chan error, 1)
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()
	go func() {
		resp, err := client.Get("http://" + listener.Addr().String())
		if err == nil {
			defer resp.Body.Close()
			var body []byte
			body, err = io.ReadAll(resp.Body)
			if err == nil && string(body) != "finished" {
				err = io.ErrUnexpectedEOF
			}
		}
		clientResult <- err
	}()
	// Release the handler even if a deadline assertion fails.
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	awaitSignal(t, started)
	cancel()
	awaitSignal(t, shuttingDown)
	select {
	case err := <-result:
		t.Fatalf("server exited before its active request finished: %v", err)
	default:
	}
	close(release)
	for _, ch := range []<-chan error{clientResult, result} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for graceful shutdown")
		}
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
