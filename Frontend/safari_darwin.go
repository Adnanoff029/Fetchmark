//go:build cgo

package main

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#cgo LDFLAGS: -framework Foundation -framework SafariServices
#import <SafariServices/SafariServices.h>

static void notifySafari(const char *id, int port, const char *token) {
    @autoreleasepool {
        NSString *extension = [[NSBundle mainBundle].bundleIdentifier stringByAppendingString:@".safari"];
        [SFSafariApplication dispatchMessageWithName:@"fetchmark-ready"
            toExtensionWithIdentifier:extension
            userInfo:@{@"requestId": @(id), @"port": @(port), @"token": @(token)}
            completionHandler:nil];
    }
}
*/
import "C"

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/Adnanoff029/Downloader/internal/engine"
	"github.com/wailsapp/wails/v3/pkg/application"
	"github.com/wailsapp/wails/v3/pkg/events"
)

func registerSafari(app *application.App, downloads *Downloads) {
	// The public URL scheme can only wake the app. It cannot submit a URL.
	pending := make(chan struct{}, 8)
	app.Event.OnApplicationEvent(events.Common.ApplicationLaunchedWithUrl, func(event *application.ApplicationEvent) {
		id, ok := strings.CutPrefix(event.Context().URL(), "fetchmark://safari/")
		if !ok || len(id) != 32 {
			return
		}
		if _, err := hex.DecodeString(id); err != nil {
			return
		}
		select {
		case pending <- struct{}{}:
			go func() {
				defer func() { <-pending }()
				downloads.receiveSafariLink(id, notifySafari)
			}()
		default:
		}
	})
}

func notifySafari(id string, port int, token string) {
	requestID, secret := C.CString(id), C.CString(token)
	defer C.free(unsafe.Pointer(requestID))
	defer C.free(unsafe.Pointer(secret))
	C.notifySafari(requestID, C.int(port), secret)
}

func (s *Downloads) receiveSafariLink(id string, notify func(string, int, string)) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return
	}
	defer listener.Close()
	token := rand.Text()
	done := make(chan struct{})
	var used atomic.Bool
	server := &http.Server{
		ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/" || r.Header.Get("Origin") != "" ||
				subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			if !used.CompareAndSwap(false, true) {
				w.WriteHeader(http.StatusConflict)
				return
			}
			defer close(done)
			s.submitSafariLink(w, r, id)
		}),
	}
	go server.Serve(listener)
	notify(id, listener.Addr().(*net.TCPAddr).Port, token)
	select {
	case <-done:
		// Let the HTTP handler flush the acknowledgement before closing.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			server.Close()
		}
	case <-time.After(15 * time.Second):
		server.Close()
	}
}

func (s *Downloads) submitSafariLink(w http.ResponseWriter, r *http.Request, id string) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	link := string(body)
	parsed, err := url.Parse(link)
	if err != nil || parsed.User != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	job, err := s.add(engine.Submission{ID: id, SourceURL: link})
	if err != nil {
		w.WriteHeader(http.StatusConflict)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"requestId": id, "jobId": job.ID})
}
