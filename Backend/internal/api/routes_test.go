package api

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Adnanoff029/Downloader/internal/api/handlers"
	"github.com/Adnanoff029/Downloader/internal/manager"
	"github.com/Adnanoff029/Downloader/internal/model"
)

const (
	testToken  = "test-session-token"
	testOrigin = "http://localhost:5173"
)

type testDownloads map[string]model.Download

func (d testDownloads) Subscribe() (<-chan manager.Event, func()) {
	ch := make(chan manager.Event)
	close(ch)
	return ch, func() {}
}

func (d testDownloads) Get(id string) (model.Download, bool) {
	job, ok := d[id]
	return job, ok
}

func (d testDownloads) List() []model.Download {
	return slices.SortedFunc(maps.Values(d), func(a, b model.Download) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
}

func (d testDownloads) EnqueueWithSHA256(id, sourceURL, destination string, expected *model.SHA256Digest) error {
	d[id] = model.Download{ID: id, SourceURL: sourceURL, Destination: destination, ExpectedSHA256: expected, Status: model.StatusQueued}
	return nil
}

func (d testDownloads) Pause(id string) error {
	job, ok := d[id]
	if !ok {
		return fmt.Errorf("download %q: %w", id, manager.ErrDownloadNotFound)
	}
	if !job.Status.CanTransitionTo(model.StatusPausing) {
		return fmt.Errorf("download %q: %w", id, manager.ErrInvalidState)
	}
	job.Status = model.StatusPausing
	d[id] = job
	return nil
}

func (d testDownloads) Resume(id string) error {
	job, ok := d[id]
	if !ok {
		return fmt.Errorf("download %q: %w", id, manager.ErrDownloadNotFound)
	}
	if job.Status != model.StatusPaused {
		return fmt.Errorf("download %q: %w", id, manager.ErrInvalidState)
	}
	job.Status = model.StatusQueued
	d[id] = job
	return nil
}

func (d testDownloads) Cancel(id string) error {
	job, ok := d[id]
	if !ok {
		return fmt.Errorf("download %q: %w", id, manager.ErrDownloadNotFound)
	}
	if job.Status == model.StatusCanceled {
		return nil
	}
	if !job.Status.CanTransitionTo(model.StatusCanceled) {
		return fmt.Errorf("download %q: %w", id, manager.ErrInvalidState)
	}
	job.Status = model.StatusCanceled
	job.Checkpoint = nil
	d[id] = job
	return nil
}

func (d testDownloads) Retry(id string) error {
	job, ok := d[id]
	if !ok {
		return fmt.Errorf("download %q: %w", id, manager.ErrDownloadNotFound)
	}
	if job.Status != model.StatusFailed {
		return fmt.Errorf("download %q: %w", id, manager.ErrInvalidState)
	}
	job.Status = model.StatusQueued
	job.DownloadedBytes = 0
	job.TotalBytes = nil
	d[id] = job
	return nil
}

func (d testDownloads) Delete(id string) error {
	job, ok := d[id]
	if !ok {
		return fmt.Errorf("download %q: %w", id, manager.ErrDownloadNotFound)
	}
	switch job.Status {
	case model.StatusCompleted, model.StatusFailed, model.StatusCanceled:
		delete(d, id)
		return nil
	default:
		return fmt.Errorf("download %q: %w", id, manager.ErrInvalidState)
	}
}

func TestDeleteDownload(t *testing.T) {
	downloads := testDownloads{
		"done":   {ID: "done", Status: model.StatusCompleted},
		"paused": {ID: "paused", Status: model.StatusPaused},
	}
	handler := NewHandler(downloads, testToken, testOrigin)
	for _, tc := range []struct {
		name, id, token string
		status          int
		code            string
	}{
		{"unauthorized", "done", "", http.StatusUnauthorized, "unauthorized"},
		{"paused", "paused", testToken, http.StatusConflict, "invalid_state"},
		{"completed", "done", testToken, http.StatusNoContent, ""},
		{"repeated", "done", testToken, http.StatusNotFound, "download_not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodDelete, "/api/v1/downloads/"+tc.id, nil)
			if tc.token != "" {
				request.Header.Set("Authorization", "Bearer "+tc.token)
			}
			before, existed := downloads[tc.id]
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("delete = %d %s, want %d", response.Code, response.Body, tc.status)
			}
			after, found := downloads[tc.id]
			if tc.status == http.StatusNoContent {
				if found || response.Body.Len() != 0 {
					t.Fatalf("delete left record or response body: %+v %s", after, response.Body)
				}
				return
			}
			var body struct {
				Error handlers.ErrorDetail `json:"error"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != tc.code || found != existed || after != before {
				t.Errorf("delete = %s, want %q and unchanged record", response.Body, tc.code)
			}
		})
	}
}

func TestRetryDownload(t *testing.T) {
	total := int64(100)
	downloads := testDownloads{
		"failed": {ID: "failed", Status: model.StatusFailed, DownloadedBytes: 40, TotalBytes: &total},
		"paused": {ID: "paused", Status: model.StatusPaused},
	}
	handler := NewHandler(downloads, testToken, testOrigin)
	retry := func(id string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/api/v1/downloads/"+id+"/retry", nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		request.Header.Set("Origin", testOrigin)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}

	response := retry("failed")
	job := downloads["failed"]
	if response.Code != http.StatusAccepted || response.Body.Len() != 0 ||
		response.Header().Get("Location") != "/api/v1/downloads/failed" ||
		response.Header().Get("Access-Control-Expose-Headers") != "Location" ||
		job.Status != model.StatusQueued || job.DownloadedBytes != 0 || job.TotalBytes != nil {
		t.Fatalf("retry = %d %v %s, job = %+v", response.Code, response.Header(), response.Body, job)
	}

	for _, tc := range []struct {
		id     string
		status int
		code   string
	}{
		{"failed", http.StatusConflict, "invalid_state"},
		{"paused", http.StatusConflict, "invalid_state"},
		{"missing", http.StatusNotFound, "download_not_found"},
	} {
		before := downloads[tc.id]
		response := retry(tc.id)
		var body struct {
			Error handlers.ErrorDetail `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if response.Code != tc.status || body.Error.Code != tc.code || downloads[tc.id] != before {
			t.Errorf("retry %q = %d %s, want %d %s and unchanged job", tc.id, response.Code, response.Body, tc.status, tc.code)
		}
	}
}

func TestCancelDownload(t *testing.T) {
	downloads := testDownloads{
		"active": {ID: "active", Status: model.StatusDownloading},
		"queued": {ID: "queued", Status: model.StatusQueued},
		"paused": {ID: "paused", Status: model.StatusPaused, Checkpoint: &model.ResumeCheckpoint{}},
		"done":   {ID: "done", Status: model.StatusCompleted},
	}
	handler := NewHandler(downloads, testToken, testOrigin)
	for _, tc := range []struct {
		name, id, token string
		status          int
		code            string
	}{
		{"unauthorized", "active", "", http.StatusUnauthorized, "unauthorized"},
		{"active", "active", testToken, http.StatusAccepted, ""},
		{"queued", "queued", testToken, http.StatusAccepted, ""},
		{"repeated", "queued", testToken, http.StatusAccepted, ""},
		{"paused", "paused", testToken, http.StatusAccepted, ""},
		{"completed", "done", testToken, http.StatusConflict, "invalid_state"},
		{"missing", "missing", testToken, http.StatusNotFound, "download_not_found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/api/v1/downloads/" + tc.id
			request := httptest.NewRequest(http.MethodPost, path+"/cancel", nil)
			request.Header.Set("Origin", testOrigin)
			if tc.token != "" {
				request.Header.Set("Authorization", "Bearer "+tc.token)
			}
			before := downloads[tc.id]
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("cancel = %d %s, want %d", response.Code, response.Body, tc.status)
			}
			job := downloads[tc.id]
			if tc.status == http.StatusAccepted {
				if job.Status != model.StatusCanceled || job.Checkpoint != nil || response.Body.Len() != 0 ||
					response.Header().Get("Location") != path || response.Header().Get("Access-Control-Expose-Headers") != "Location" {
					t.Fatalf("cancel = %v %s, job = %+v", response.Header(), response.Body, job)
				}
				return
			}
			var body struct {
				Error handlers.ErrorDetail `json:"error"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != tc.code || job != before {
				t.Errorf("error = %+v, want %q and unchanged job, got %+v", body.Error, tc.code, job)
			}
		})
	}
}

func TestResumeDownload(t *testing.T) {
	downloads := testDownloads{"paused": {ID: "paused", Status: model.StatusPaused}}
	handler := NewHandler(downloads, testToken, testOrigin)
	resume := func(id string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/api/v1/downloads/"+id+"/resume", nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		request.Header.Set("Origin", testOrigin)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		return response
	}

	response := resume("paused")
	if response.Code != http.StatusAccepted || response.Body.Len() != 0 ||
		response.Header().Get("Location") != "/api/v1/downloads/paused" ||
		response.Header().Get("Access-Control-Expose-Headers") != "Location" ||
		downloads["paused"].Status != model.StatusQueued {
		t.Fatalf("resume = %d %v %s, job = %+v", response.Code, response.Header(), response.Body, downloads["paused"])
	}

	for _, tc := range []struct {
		id     string
		status int
		code   string
	}{
		{"paused", http.StatusConflict, "invalid_state"},
		{"missing", http.StatusNotFound, "download_not_found"},
	} {
		response := resume(tc.id)
		var body struct {
			Error handlers.ErrorDetail `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if response.Code != tc.status || body.Error.Code != tc.code {
			t.Errorf("resume %q = %d %s, want %d %s", tc.id, response.Code, response.Body, tc.status, tc.code)
		}
	}
}

func TestPauseDownload(t *testing.T) {
	downloads := testDownloads{
		"active": {ID: "active", Status: model.StatusDownloading},
		"queued": {ID: "queued", Status: model.StatusQueued},
		"paused": {ID: "paused", Status: model.StatusPaused},
	}
	handler := NewHandler(downloads, testToken, testOrigin)
	for _, tc := range []struct {
		name, id, token string
		status          int
		code            string
	}{
		{"unauthorized", "active", "", http.StatusUnauthorized, "unauthorized"},
		{"accepted", "active", testToken, http.StatusAccepted, ""},
		{"repeated", "active", testToken, http.StatusConflict, "invalid_state"},
		{"missing", "missing", testToken, http.StatusNotFound, "download_not_found"},
		{"queued", "queued", testToken, http.StatusConflict, "invalid_state"},
		{"paused", "paused", testToken, http.StatusConflict, "invalid_state"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/api/v1/downloads/" + tc.id
			request := httptest.NewRequest(http.MethodPost, path+"/pause", nil)
			request.Header.Set("Origin", testOrigin)
			if tc.token != "" {
				request.Header.Set("Authorization", "Bearer "+tc.token)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("pause = %d %s, want %d", response.Code, response.Body, tc.status)
			}
			if tc.status == http.StatusAccepted {
				if downloads[tc.id].Status != model.StatusPausing || response.Header().Get("Location") != path ||
					response.Header().Get("Access-Control-Expose-Headers") != "Location" || response.Body.Len() != 0 {
					t.Fatalf("pause = %v %s, job = %+v", response.Header(), response.Body, downloads[tc.id])
				}
				return
			}
			var body struct {
				Error handlers.ErrorDetail `json:"error"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != tc.code {
				t.Errorf("error = %+v, want %q", body.Error, tc.code)
			}
		})
	}
}

func TestDownloadsList(t *testing.T) {
	downloads := testDownloads{}
	handler := NewHandler(downloads, testToken, testOrigin)
	list := func(query string) string {
		t.Helper()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/downloads"+query, nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json" {
			t.Fatalf("list = %d %v %s", response.Code, response.Header(), response.Body)
		}
		return strings.TrimSpace(response.Body.String())
	}

	if got := list(""); got != "[]" {
		t.Fatalf("empty list = %s, want []", got)
	}
	downloads["old"] = model.Download{ID: "old", Destination: "old.bin", Status: model.StatusCompleted}
	downloads["new"] = model.Download{
		ID: "new", Destination: "new.bin", Status: model.StatusQueued,
		CreatedAt: time.Now(), SourceURL: "https://example.com/private",
	}
	const newest = `{"id":"new","destination":"new.bin","status":"queued","downloaded_bytes":0,"total_bytes":null}`
	const oldest = `{"id":"old","destination":"old.bin","status":"completed","downloaded_bytes":0,"total_bytes":null}`
	for _, tc := range []struct{ query, want string }{
		{"", "[" + newest + "," + oldest + "]"},
		{"?status=queued", "[" + newest + "]"},
		{"?status=paused", "[]"},
		{"?limit=1", "[" + newest + "]"},
		{"?limit=1&offset=1", "[" + oldest + "]"},
		{"?offset=2", "[]"},
		{"?status=completed&offset=1", "[]"},
	} {
		if got := list(tc.query); got != tc.want {
			t.Errorf("list %q = %s, want %s", tc.query, got, tc.want)
		}
	}

	downloads["cancelled"] = model.Download{ID: "cancelled", Status: model.StatusCanceled}
	downloads["latest"] = model.Download{ID: "latest", Status: model.StatusCanceled, CreatedAt: time.Now()}
	if got := list("?status=canceled&limit=1&offset=1"); !strings.Contains(got, `"id":"cancelled"`) {
		t.Errorf("second canceled job = %s, want cancelled", got)
	}
}

func TestDownloadsListPageSize(t *testing.T) {
	downloads := testDownloads{}
	for i := range 101 {
		id := strconv.Itoa(i)
		downloads[id] = model.Download{ID: id, Status: model.StatusQueued}
	}
	handler := NewHandler(downloads, testToken, testOrigin)
	for _, tc := range []struct {
		query string
		want  int
	}{
		{"", 50},
		{"?limit=100", 100},
		{"?limit=100&offset=100", 1},
	} {
		request := httptest.NewRequest(http.MethodGet, "/api/v1/downloads"+tc.query, nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		var jobs []handlers.DownloadResponse
		if err := json.Unmarshal(response.Body.Bytes(), &jobs); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusOK || len(jobs) != tc.want {
			t.Errorf("list %q = %d with %d jobs, want 200 with %d", tc.query, response.Code, len(jobs), tc.want)
		}
	}
}

func TestDownloadsListInvalidQuery(t *testing.T) {
	handler := NewHandler(testDownloads{}, testToken, testOrigin)
	for _, tc := range []struct{ query, code string }{
		{"status=unknown", "invalid_status"},
		{"status=queued&status=failed", "invalid_status"},
		{"limit=0", "invalid_limit"},
		{"limit=101", "invalid_limit"},
		{"limit=", "invalid_limit"},
		{"limit=1&limit=2", "invalid_limit"},
		{"offset=-1", "invalid_offset"},
		{"offset=abc", "invalid_offset"},
		{"offset=999999999999999999999", "invalid_offset"},
		{"status=%zz", "invalid_query"},
	} {
		request := httptest.NewRequest(http.MethodGet, "/api/v1/downloads?"+tc.query, nil)
		request.Header.Set("Authorization", "Bearer "+testToken)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		var body struct {
			Error handlers.ErrorDetail `json:"error"`
		}
		if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if response.Code != http.StatusBadRequest || body.Error.Code != tc.code {
			t.Errorf("list %q = %d %s, want 400 %s", tc.query, response.Code, response.Body, tc.code)
		}
	}
}

func TestDownloadLookup(t *testing.T) {
	zero := int64(0)
	downloads := testDownloads{
		"active": {ID: "active", Destination: "result.bin", Status: model.StatusDownloading, DownloadedBytes: 5},
		"empty":  {ID: "empty", Destination: "empty.bin", Status: model.StatusCompleted, TotalBytes: &zero},
	}
	for _, tc := range []struct {
		name, id, token, authorization, origin string
		status                                 int
		body                                   string
	}{
		{"unknown size", "active", testToken, "Bearer " + testToken, testOrigin, http.StatusOK,
			`{"id":"active","destination":"result.bin","status":"downloading","downloaded_bytes":5,"total_bytes":null}`},
		{"zero size", "empty", testToken, "Bearer " + testToken, "", http.StatusOK,
			`{"id":"empty","destination":"empty.bin","status":"completed","downloaded_bytes":0,"total_bytes":0}`},
		{"unknown ID", "missing", testToken, "Bearer " + testToken, "", http.StatusNotFound,
			`{"error":{"code":"download_not_found","message":"Download not found"}}`},
		{"missing token", "active", testToken, "", "", http.StatusUnauthorized,
			`{"error":{"code":"unauthorized","message":"A valid bearer token is required"}}`},
		{"unconfigured token", "active", "", "Bearer ", "", http.StatusUnauthorized,
			`{"error":{"code":"unauthorized","message":"A valid bearer token is required"}}`},
		{"wrong token", "active", testToken, "Bearer wrong", "", http.StatusUnauthorized,
			`{"error":{"code":"unauthorized","message":"A valid bearer token is required"}}`},
		{"disallowed origin", "active", testToken, "Bearer " + testToken, "http://localhost:5174", http.StatusForbidden,
			`{"error":{"code":"origin_not_allowed","message":"Origin is not allowed"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, "/api/v1/downloads/"+tc.id, nil)
			if tc.authorization != "" {
				request.Header.Set("Authorization", tc.authorization)
			}
			if tc.origin != "" {
				request.Header.Set("Origin", tc.origin)
			}
			response := httptest.NewRecorder()
			NewHandler(downloads, tc.token, testOrigin).ServeHTTP(response, request)
			if response.Code != tc.status || response.Header().Get("Content-Type") != "application/json" ||
				strings.TrimSpace(response.Body.String()) != tc.body {
				t.Fatalf("response = %d %v %s, want %d %s", response.Code, response.Header(), response.Body, tc.status, tc.body)
			}
			wantOrigin := ""
			if tc.origin == testOrigin {
				wantOrigin = testOrigin
			}
			if got := response.Header().Get("Access-Control-Allow-Origin"); got != wantOrigin {
				t.Errorf("allow origin = %q, want %q", got, wantOrigin)
			}
		})
	}
}

func TestCreateDownloadRequest(t *testing.T) {
	const valid = `{"source_url":"https://example.com/file","destination":"file"}`
	for _, tc := range []struct {
		name, body, code string
		status           int
	}{
		{"at size limit", valid + strings.Repeat(" ", (16<<10)-len(valid)), "", http.StatusCreated},
		{"empty", "", "invalid_json", http.StatusBadRequest},
		{"malformed", `{"source_url":`, "invalid_json", http.StatusBadRequest},
		{"wrong field type", `{"source_url":5}`, "invalid_json", http.StatusBadRequest},
		{"null", `null`, "invalid_json", http.StatusBadRequest},
		{"unknown field", `{"file":"file"}`, "invalid_json", http.StatusBadRequest},
		{"multiple objects", valid + valid, "invalid_json", http.StatusBadRequest},
		{"oversized object", `{"source_url":"` + strings.Repeat("x", 16<<10) + `"}`, "request_body_too_large", http.StatusRequestEntityTooLarge},
		{"oversized after object", valid + strings.Repeat(" ", 16<<10), "request_body_too_large", http.StatusRequestEntityTooLarge},
		{"invalid URL", `{"source_url":"file:///file","destination":"file"}`, "invalid_url", http.StatusBadRequest},
		{"missing URL", `{"destination":"file"}`, "invalid_url", http.StatusBadRequest},
		{"invalid destination", `{"source_url":"https://example.com/file","destination":"../file"}`, "invalid_destination", http.StatusBadRequest},
		{"missing destination", `{"source_url":"https://example.com/file"}`, "invalid_destination", http.StatusBadRequest},
		{"empty checksum", `{"source_url":"https://example.com/file","destination":"file","expected_sha256":""}`, "invalid_sha256", http.StatusBadRequest},
		{"short checksum", `{"source_url":"https://example.com/file","destination":"file","expected_sha256":"abcd"}`, "invalid_sha256", http.StatusBadRequest},
		{"invalid hex", `{"source_url":"https://example.com/file","destination":"file","expected_sha256":"` + strings.Repeat("g", 64) + `"}`, "invalid_sha256", http.StatusBadRequest},
		{"null checksum", `{"source_url":"https://example.com/file","destination":"file","expected_sha256":null}`, "invalid_sha256", http.StatusBadRequest},
		{"numeric checksum", `{"source_url":"https://example.com/file","destination":"file","expected_sha256":42}`, "invalid_sha256", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			downloads := testDownloads{}
			handler := NewHandler(downloads, testToken, testOrigin)
			request := httptest.NewRequest(http.MethodPost, "/api/v1/downloads", strings.NewReader(tc.body))
			request.Header.Set("Authorization", "Bearer "+testToken)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tc.status {
				t.Fatalf("response = %d %s, want %d", response.Code, response.Body, tc.status)
			}
			if tc.code == "" {
				if len(downloads) != 1 {
					t.Fatalf("created %d jobs, want one", len(downloads))
				}
				return
			}
			if len(downloads) != 0 {
				t.Errorf("invalid request enqueued %d jobs", len(downloads))
			}
			var body struct {
				Error handlers.ErrorDetail `json:"error"`
			}
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body.Error.Code != tc.code || body.Error.Message == "" {
				t.Errorf("error = %+v, want code %q and a message", body.Error, tc.code)
			}
		})
	}
}

func TestRequestSecretsStayOutOfAPIErrors(t *testing.T) {
	handler := NewHandler(testDownloads{}, testToken, testOrigin)
	for _, auth := range []string{testToken, "private-bearer"} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/downloads?token=private-query",
			strings.NewReader(`{"source_url":"ftp://example.com/?key=private-url","destination":"file"}`))
		req.Header.Set("Authorization", "Bearer "+auth)
		req.Header.Set("Cookie", "session=private-cookie")
		resp := httptest.NewRecorder()
		handler.ServeHTTP(resp, req)
		want := http.StatusUnauthorized
		if auth == testToken {
			want = http.StatusBadRequest
		}
		if resp.Code != want {
			t.Fatalf("status = %d, want %d", resp.Code, want)
		}
		output := fmt.Sprint(resp.Header()) + resp.Body.String()
		if strings.Contains(output, "private-") || strings.Contains(output, testToken) {
			t.Fatal("API error exposed request details")
		}
	}
}

func TestCreateAndGetDownload(t *testing.T) {
	downloads := testDownloads{}
	handler := NewHandler(downloads, testToken, testOrigin)
	const sourceURL = "https://example.com/file?secret=test-value"
	const destination = "file.bin"
	body := `{"source_url":"` + sourceURL + `","destination":"` + destination + `","expected_sha256":"` + strings.Repeat("AB", 32) + `"}`
	post := httptest.NewRequest(http.MethodPost, "/api/v1/downloads", strings.NewReader(body))
	post.Header.Set("Authorization", "Bearer "+testToken)
	post.Header.Set("Origin", testOrigin)
	created := httptest.NewRecorder()
	handler.ServeHTTP(created, post)
	if created.Code != http.StatusCreated || created.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("create = %d %v %s", created.Code, created.Header(), created.Body)
	}
	var job handlers.DownloadResponse
	if err := json.Unmarshal(created.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}
	if job.ID == "" || job.Destination != destination || job.Status != model.StatusQueued || job.DownloadedBytes != 0 || job.TotalBytes != nil {
		t.Fatalf("unexpected created job: %+v", job)
	}
	if got := downloads[job.ID].SourceURL; got != sourceURL {
		t.Errorf("enqueued URL = %q, want %q", got, sourceURL)
	}
	if digest := downloads[job.ID].ExpectedSHA256; digest == nil || digest[0] != 0xab || digest[31] != 0xab {
		t.Errorf("enqueued checksum = %x", digest)
	}
	if strings.Contains(created.Body.String(), "test-value") {
		t.Error("create response includes the source URL query value")
	}
	location := created.Header().Get("Location")
	if location != "/api/v1/downloads/"+job.ID || created.Header().Get("Access-Control-Expose-Headers") != "Location" {
		t.Fatalf("create response headers = %v", created.Header())
	}
	get := httptest.NewRequest(http.MethodGet, location, nil)
	get.Header.Set("Authorization", "Bearer "+testToken)
	snapshot := httptest.NewRecorder()
	handler.ServeHTTP(snapshot, get)
	if snapshot.Code != http.StatusOK || snapshot.Body.String() != created.Body.String() {
		t.Fatalf("lookup = %d %s, want 200 %s", snapshot.Code, snapshot.Body, created.Body)
	}
}

func TestDownloadPreflight(t *testing.T) {
	handler := NewHandler(testDownloads{}, testToken, testOrigin)
	for _, tc := range []struct {
		path, method, headers, methods string
	}{
		{"/api/v1/downloads/unknown", http.MethodGet, "Authorization", "GET, HEAD, DELETE"},
		{"/api/v1/events", http.MethodGet, "Authorization", "GET, HEAD"},
		{"/api/v1/downloads/done", http.MethodDelete, "Authorization", "GET, HEAD, DELETE"},
		{"/api/v1/downloads", http.MethodGet, "Authorization, Content-Type", "GET, HEAD, POST"},
		{"/api/v1/downloads", http.MethodPost, "Authorization, Content-Type", "GET, HEAD, POST"},
		{"/api/v1/downloads/active/pause", http.MethodPost, "Authorization", "POST"},
		{"/api/v1/downloads/paused/resume", http.MethodPost, "Authorization", "POST"},
		{"/api/v1/downloads/active/cancel", http.MethodPost, "Authorization", "POST"},
		{"/api/v1/downloads/failed/retry", http.MethodPost, "Authorization", "POST"},
	} {
		request := httptest.NewRequest(http.MethodOptions, tc.path, nil)
		request.Header.Set("Origin", testOrigin)
		request.Header.Set("Access-Control-Request-Method", tc.method)
		request.Header.Set("Access-Control-Request-Headers", "authorization")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusNoContent || response.Header().Get("Access-Control-Allow-Origin") != testOrigin ||
			response.Header().Get("Access-Control-Allow-Headers") != tc.headers || response.Header().Get("Access-Control-Allow-Methods") != tc.methods {
			t.Fatalf("preflight %s %s = %d %v %s", tc.method, tc.path, response.Code, response.Header(), response.Body)
		}
	}
}

func TestHealthIsPublic(t *testing.T) {
	response := httptest.NewRecorder()
	NewHandler(testDownloads{}, "", "").ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if response.Code != http.StatusOK || response.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("health = %d %s", response.Code, response.Body)
	}
}
