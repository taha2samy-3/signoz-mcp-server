package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	logpkg "github.com/SigNoz/signoz-mcp-server/pkg/log"
)

func TestNormalizeLogPipelineVersion(t *testing.T) {
	tests := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{"", "latest", false},
		{"  latest ", "latest", false},
		{"1", "1", false},
		{"127", "127", false},
		{"0", "", true},
		{"-1", "", true},
		{"128", "", true},
		{"abc", "", true},
		{"1/../../etc", "", true},
	}
	for _, tc := range tests {
		got, err := NormalizeLogPipelineVersion(tc.in)
		if (err != nil) != tc.wantErr {
			t.Errorf("NormalizeLogPipelineVersion(%q) err=%v wantErr=%v", tc.in, err, tc.wantErr)
			continue
		}
		if got != tc.want {
			t.Errorf("NormalizeLogPipelineVersion(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestGetLogPipelines_UsesNormalizedVersionPath(t *testing.T) {
	var gotMethod, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"version":3,"pipelines":[],"history":[]}}`))
	}))
	t.Cleanup(srv.Close)

	c := NewClient(logpkg.New("error"), srv.URL, "test-key", "SIGNOZ-API-KEY", nil)
	if _, err := c.GetLogPipelines(context.Background(), "3"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotMethod != http.MethodGet || gotPath != "/api/v1/logs/pipelines/3" {
		t.Fatalf("got %s %s, want GET /api/v1/logs/pipelines/3", gotMethod, gotPath)
	}

	if _, err := c.GetLogPipelines(context.Background(), "128"); err == nil {
		t.Fatal("expected error for version 128 exceeding SigNoz int8 limit")
	}
}

func TestPreviewLogPipelines_RetriesOn503(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/logs/pipelines/preview" || r.Method != http.MethodPost {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"error"}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"logs":[],"collectorLogs":[]}}`))
	}))
	t.Cleanup(srv.Close)

	c := NewClient(logpkg.New("error"), srv.URL, "test-key", "SIGNOZ-API-KEY", nil)
	if _, err := c.PreviewLogPipelines(context.Background(), []byte(`{"pipelines":[],"logs":[]}`)); err != nil {
		t.Fatalf("expected preview retry to succeed, got %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected 2 attempts for replay-safe preview POST, got %d", got)
	}
}

func TestApplyLogPipelines_DoesNotRetryOn503(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/logs/pipelines" || r.Method != http.MethodPost {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		attempts.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"status":"error"}`))
	}))
	t.Cleanup(srv.Close)

	c := NewClient(logpkg.New("error"), srv.URL, "test-key", "SIGNOZ-API-KEY", nil)
	if _, err := c.ApplyLogPipelines(context.Background(), []byte(`{"pipelines":[]}`)); err == nil {
		t.Fatal("expected error from 503 apply response")
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("expected exactly 1 attempt for mutating apply POST, got %d", got)
	}
}
