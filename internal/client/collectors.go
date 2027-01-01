package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
)

// CollectorClient covers the collector settings of SigNoz Community Plus. Other
// SigNoz servers answer these routes with a web page or 404.
type CollectorClient interface {
	ListCollectorClusters(ctx context.Context) (json.RawMessage, error)
	GetCollectorCluster(ctx context.Context, id string) (json.RawMessage, error)
	CreateCollectorCluster(ctx context.Context, body []byte) (json.RawMessage, error)
	UpdateCollectorCluster(ctx context.Context, id string, body []byte) (json.RawMessage, error)
	DeleteCollectorCluster(ctx context.Context, id string) error
	RotateCollectorClusterToken(ctx context.Context, id string) (json.RawMessage, error)
	ListCollectorClusterVersions(ctx context.Context, id string) (json.RawMessage, error)
	ApplyCollectorCluster(ctx context.Context, id string, body []byte) (json.RawMessage, error)

	ListCollectorSources(ctx context.Context) (json.RawMessage, error)
	GetCollectorSource(ctx context.Context, id string) (json.RawMessage, error)
	GetCollectorSourceStatus(ctx context.Context, id, window, cluster string) (json.RawMessage, error)
	CreateCollectorSource(ctx context.Context, body []byte) (json.RawMessage, error)
	UpdateCollectorSource(ctx context.Context, id string, body []byte) (json.RawMessage, error)
	DeleteCollectorSource(ctx context.Context, id string) error

	ListCollectorPipelines(ctx context.Context, signal string) (json.RawMessage, error)
	PreviewCollectorPipeline(ctx context.Context, signal string, body []byte) (json.RawMessage, error)
	CreateCollectorPipeline(ctx context.Context, body []byte) (json.RawMessage, error)
	UpdateCollectorPipeline(ctx context.Context, id string, body []byte) (json.RawMessage, error)
	SwitchCollectorPipeline(ctx context.Context, id string, enabled bool) (json.RawMessage, error)
	DeleteCollectorPipeline(ctx context.Context, id string) error
	ReorderCollectorPipelines(ctx context.Context, body []byte) error

	ListCollectorSecrets(ctx context.Context) (json.RawMessage, error)
	CreateCollectorSecret(ctx context.Context, body []byte) (json.RawMessage, error)
	ReplaceCollectorSecret(ctx context.Context, id string, body []byte) (json.RawMessage, error)
	DeleteCollectorSecret(ctx context.Context, id string) error

	ExportCollectorSettings(ctx context.Context, signal string) (json.RawMessage, error)
	ImportCollectorSettings(ctx context.Context, body []byte) (json.RawMessage, error)
}

func (s *SigNoz) ListCollectorClusters(ctx context.Context) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+"/api/v1/collectors/clusters", nil, DefaultQueryTimeout)
}

func (s *SigNoz) GetCollectorCluster(ctx context.Context, id string) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+fmt.Sprintf("/api/v1/collectors/clusters/%s", url.PathEscape(id)), nil, DefaultQueryTimeout)
}

func (s *SigNoz) CreateCollectorCluster(ctx context.Context, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+"/api/v1/collectors/clusters", body, DefaultQueryTimeout)
}

func (s *SigNoz) UpdateCollectorCluster(ctx context.Context, id string, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPut, s.baseURL+fmt.Sprintf("/api/v1/collectors/clusters/%s", url.PathEscape(id)), body, DefaultQueryTimeout)
}

func (s *SigNoz) DeleteCollectorCluster(ctx context.Context, id string) error {
	_, err := s.doRequest(ctx, http.MethodDelete, s.baseURL+fmt.Sprintf("/api/v1/collectors/clusters/%s", url.PathEscape(id)), nil, DefaultQueryTimeout)
	return err
}

func (s *SigNoz) RotateCollectorClusterToken(ctx context.Context, id string) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+fmt.Sprintf("/api/v1/collectors/clusters/%s/token", url.PathEscape(id)), nil, DefaultQueryTimeout)
}

func (s *SigNoz) ListCollectorClusterVersions(ctx context.Context, id string) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+fmt.Sprintf("/api/v1/collectors/clusters/%s/versions", url.PathEscape(id)), nil, DefaultQueryTimeout)
}

func (s *SigNoz) ApplyCollectorCluster(ctx context.Context, id string, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+fmt.Sprintf("/api/v1/collectors/clusters/%s/versions", url.PathEscape(id)), body, DefaultQueryTimeout)
}

func (s *SigNoz) ListCollectorSources(ctx context.Context) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+"/api/v1/collectors/sources", nil, DefaultQueryTimeout)
}

func (s *SigNoz) GetCollectorSource(ctx context.Context, id string) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+fmt.Sprintf("/api/v1/collectors/sources/%s", url.PathEscape(id)), nil, DefaultQueryTimeout)
}

func (s *SigNoz) GetCollectorSourceStatus(ctx context.Context, id, window, cluster string) (json.RawMessage, error) {
	query := url.Values{}
	if window != "" {
		query.Set("window", window)
	}
	if cluster != "" {
		query.Set("cluster", cluster)
	}
	return s.doRequest(ctx, http.MethodGet, s.baseURL+fmt.Sprintf("/api/v1/collectors/sources/%s/status?%s", url.PathEscape(id), query.Encode()), nil, DefaultQueryTimeout)
}

func (s *SigNoz) CreateCollectorSource(ctx context.Context, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+"/api/v1/collectors/sources", body, DefaultQueryTimeout)
}

func (s *SigNoz) UpdateCollectorSource(ctx context.Context, id string, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPut, s.baseURL+fmt.Sprintf("/api/v1/collectors/sources/%s", url.PathEscape(id)), body, DefaultQueryTimeout)
}

func (s *SigNoz) DeleteCollectorSource(ctx context.Context, id string) error {
	_, err := s.doRequest(ctx, http.MethodDelete, s.baseURL+fmt.Sprintf("/api/v1/collectors/sources/%s", url.PathEscape(id)), nil, DefaultQueryTimeout)
	return err
}

func (s *SigNoz) ListCollectorPipelines(ctx context.Context, signal string) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+fmt.Sprintf("/api/v1/collectors/pipelines?signal=%s", url.QueryEscape(signal)), nil, DefaultQueryTimeout)
}

// A preview only reads stored telemetry, so retries are safe.
func (s *SigNoz) PreviewCollectorPipeline(ctx context.Context, signal string, body []byte) (json.RawMessage, error) {
	return s.doReplaySafePost(ctx, s.baseURL+fmt.Sprintf("/api/v1/collectors/preview/%s", url.PathEscape(signal)), body, DefaultQueryTimeout)
}

func (s *SigNoz) CreateCollectorPipeline(ctx context.Context, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+"/api/v1/collectors/pipelines", body, DefaultQueryTimeout)
}

func (s *SigNoz) UpdateCollectorPipeline(ctx context.Context, id string, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPut, s.baseURL+fmt.Sprintf("/api/v1/collectors/pipelines/%s", url.PathEscape(id)), body, DefaultQueryTimeout)
}

func (s *SigNoz) SwitchCollectorPipeline(ctx context.Context, id string, enabled bool) (json.RawMessage, error) {
	body := fmt.Appendf(nil, `{"enabled":%t}`, enabled)
	return s.doRequest(ctx, http.MethodPatch, s.baseURL+fmt.Sprintf("/api/v1/collectors/pipelines/%s", url.PathEscape(id)), body, DefaultQueryTimeout)
}

func (s *SigNoz) DeleteCollectorPipeline(ctx context.Context, id string) error {
	_, err := s.doRequest(ctx, http.MethodDelete, s.baseURL+fmt.Sprintf("/api/v1/collectors/pipelines/%s", url.PathEscape(id)), nil, DefaultQueryTimeout)
	return err
}

func (s *SigNoz) ReorderCollectorPipelines(ctx context.Context, body []byte) error {
	_, err := s.doRequest(ctx, http.MethodPut, s.baseURL+"/api/v1/collectors/pipelines/order", body, DefaultQueryTimeout)
	return err
}

func (s *SigNoz) ListCollectorSecrets(ctx context.Context) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodGet, s.baseURL+"/api/v1/collectors/secrets", nil, DefaultQueryTimeout)
}

func (s *SigNoz) CreateCollectorSecret(ctx context.Context, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+"/api/v1/collectors/secrets", body, DefaultQueryTimeout)
}

func (s *SigNoz) ReplaceCollectorSecret(ctx context.Context, id string, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPut, s.baseURL+fmt.Sprintf("/api/v1/collectors/secrets/%s", url.PathEscape(id)), body, DefaultQueryTimeout)
}

func (s *SigNoz) DeleteCollectorSecret(ctx context.Context, id string) error {
	_, err := s.doRequest(ctx, http.MethodDelete, s.baseURL+fmt.Sprintf("/api/v1/collectors/secrets/%s", url.PathEscape(id)), nil, DefaultQueryTimeout)
	return err
}

func (s *SigNoz) ExportCollectorSettings(ctx context.Context, signal string) (json.RawMessage, error) {
	query := url.Values{}
	if signal != "" {
		query.Set("signal", signal)
	}
	return s.doRequest(ctx, http.MethodGet, s.baseURL+fmt.Sprintf("/api/v1/collectors/settings?%s", query.Encode()), nil, DefaultQueryTimeout)
}

func (s *SigNoz) ImportCollectorSettings(ctx context.Context, body []byte) (json.RawMessage, error) {
	return s.doRequest(ctx, http.MethodPost, s.baseURL+"/api/v1/collectors/settings", body, DefaultQueryTimeout)
}
