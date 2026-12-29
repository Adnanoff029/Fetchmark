package store

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadValidatesSnapshot(t *testing.T) {
	tests := []struct {
		name      string
		data      string
		wantError string
	}{
		{
			name: "accepts interrupted and canceled jobs",
			data: `{"version":1,"jobs":[{"id":"a","status":"downloading"},{"id":"b","status":"pausing"},{"id":"c","status":"canceled"}]}`,
		},
		{
			name:      "empty job ID",
			data:      `{"version":1,"jobs":[{"status":"paused"}]}`,
			wantError: "empty ID",
		},
		{
			name:      "duplicate job ID",
			data:      `{"version":1,"jobs":[{"id":"a","status":"paused"},{"id":"a","status":"completed"}]}`,
			wantError: "duplicate job ID",
		},
		{
			name:      "unknown job status",
			data:      `{"version":1,"jobs":[{"id":"a","status":"waiting"}]}`,
			wantError: "unknown status",
		},
		{
			name:      "unknown job in queue",
			data:      `{"version":1,"queue":["a"]}`,
			wantError: "unknown job",
		},
		{
			name:      "non-queued job in queue",
			data:      `{"version":1,"jobs":[{"id":"a","status":"paused"}],"queue":["a"]}`,
			wantError: `in status "paused"`,
		},
		{
			name:      "duplicate queue entry",
			data:      `{"version":1,"jobs":[{"id":"a","status":"queued"}],"queue":["a","a"]}`,
			wantError: "duplicate queue entry",
		},
		{
			name:      "queued job missing from queue",
			data:      `{"version":1,"jobs":[{"id":"a","status":"queued"}],"queue":[]}`,
			wantError: "missing from the queue",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "jobs.json")
			if err := os.WriteFile(path, []byte(test.data), 0o600); err != nil {
				t.Fatal(err)
			}

			_, err := Load(path)
			if test.wantError == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.wantError) {
				t.Fatalf("Load error = %v, want error containing %q", err, test.wantError)
			}
		})
	}
}
