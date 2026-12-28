package client

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// SigNoz parses numeric pipeline config versions with strconv.ParseInt(..., 0, 8).
const MaxLogPipelineVersion = 127

func NormalizeLogPipelineVersion(version string) (string, error) {
	trimmed := strings.TrimSpace(version)
	if trimmed == "" || strings.EqualFold(trimmed, "latest") {
		return "latest", nil
	}
	parsed, err := strconv.Atoi(trimmed)
	if err != nil || parsed <= 0 || parsed > MaxLogPipelineVersion {
		return "", fmt.Errorf("invalid log pipeline version %q: must be \"latest\" or an integer from 1 to %d", version, MaxLogPipelineVersion)
	}
	return strconv.Itoa(parsed), nil
}

func (s *SigNoz) GetLogPipelines(ctx context.Context, version string) (json.RawMessage, error) {
	normalized, err := NormalizeLogPipelineVersion(version)
	if err != nil {
		return nil, err
	}
	s.logger.DebugContext(s.ensureTenantContext(ctx), "Fetching log pipelines", slog.String("version", normalized))
	return s.doRequest(ctx, http.MethodGet, fmt.Sprintf(s.baseURL+"/api/v1/logs/pipelines/%s", url.PathEscape(normalized)), nil, DefaultQueryTimeout)
}

// Preview only simulates processing in memory, so retries are safe.
func (s *SigNoz) PreviewLogPipelines(ctx context.Context, body []byte) (json.RawMessage, error) {
	s.logger.DebugContext(s.ensureTenantContext(ctx), "Previewing log pipelines", slog.Int("request.body.size_bytes", len(body)))
	return s.doReplaySafePost(ctx, s.baseURL+"/api/v1/logs/pipelines/preview", body, DefaultQueryTimeout)
}

// Apply creates a new config version on every call, so do not auto-retry on transport failures.
func (s *SigNoz) ApplyLogPipelines(ctx context.Context, body []byte) (json.RawMessage, error) {
	s.logger.DebugContext(s.ensureTenantContext(ctx), "Applying log pipelines", slog.Int("request.body.size_bytes", len(body)))
	return s.doRequest(ctx, http.MethodPost, s.baseURL+"/api/v1/logs/pipelines", body, DefaultQueryTimeout)
}
