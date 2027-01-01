package tools

import (
	"net/http"
	"reflect"
	"strings"
	"testing"

	mcp "github.com/SigNoz/signoz-mcp-server/internal/mcpcontract"
)

const (
	testClusterID  = "0199a7c0-0000-7000-8000-000000000001"
	testPipelineID = "0199a7c0-0000-7000-8000-000000000002"
	testSourceID   = "0199a7c0-0000-7000-8000-000000000003"
)

const savedLogPipelines = `{"status":"success","data":[{"id":"` + testPipelineID + `","signal":"logs","name":"noise","description":"old","enabled":true,
	"allClusters":false,"clusterIds":["` + testClusterID + `"],"logRules":[{"type":"drop_log","service":"web"}],"clusters":[],"createdBy":"a"}]}`

func requestBody(t *testing.T, r recordedRequest) map[string]any {
	t.Helper()
	return successJSON(t, r.Body)
}

func assertCode(t *testing.T, res *mcp.CallToolResult, err error, want string) {
	t.Helper()
	if err != nil || !res.IsError || resultCode(t, res) != want {
		t.Fatalf("got err=%v code=%q content=%v, want %s", err, resultCode(t, res), res.Content, want)
	}
}

func assertSuccess(t *testing.T, res *mcp.CallToolResult, err error) map[string]any {
	t.Helper()
	if err != nil || res.IsError {
		t.Fatalf("unexpected error: err=%v content=%v", err, res.Content)
	}
	return successJSON(t, textContent(t, res))
}

func TestCollectorTools_ExplainServersWithoutCollectorSettings(t *testing.T) {
	for name, serve := range map[string]func(http.ResponseWriter, *http.Request){
		"web page":  func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("<!doctype html><html></html>")) },
		"plain 404": http.NotFound,
	} {
		t.Run(name, func(t *testing.T) {
			h, _ := newAIToolsHandler(t, serve)
			res, err := h.handleListCollectorClusters(testCtx(), makeToolRequest("signoz_list_collector_clusters", nil))
			assertCode(t, res, err, CodeUnsupported)
		})
	}
}

func TestCollectorTools_PropagatePermissionDenied(t *testing.T) {
	h, _ := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(forbiddenBody))
	})
	res, err := h.handleApplyCollectorCluster(testCtx(), makeToolRequest("signoz_apply_collector_cluster", map[string]any{"id": testClusterID}))
	assertCode(t, res, err, CodePermissionDenied)
}

func TestGetCollectorCluster_ReturnsOnlyTheRequestedYAML(t *testing.T) {
	h, _ := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/versions") {
			_, _ = w.Write([]byte(`{"status":"success","data":[{"version":2,"state":"applied","yaml":"two"},{"version":1,"state":"applied","yaml":"one"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"id":"` + testClusterID + `","configState":"applied"}}`))
	})
	call := func(args map[string]any) (*mcp.CallToolResult, error) {
		args["id"] = testClusterID
		return h.handleGetCollectorCluster(testCtx(), makeToolRequest("signoz_get_collector_cluster", args))
	}

	res, err := call(map[string]any{"version": "1"})
	versions := assertSuccess(t, res, err)["versions"].([]any)
	if versions[0].(map[string]any)["yaml"] != nil || versions[1].(map[string]any)["yaml"] != "one" {
		t.Fatalf("got %v, want YAML only on version 1", versions)
	}
	res, err = call(map[string]any{})
	if text := assertSuccess(t, res, err); strings.Contains(textContent(t, res), "yaml") {
		t.Fatalf("history has YAML: %v", text)
	}
	res, err = call(map[string]any{"version": 9})
	assertCode(t, res, err, CodeNotFound)
}

func TestUpdateCollectorCluster_KeepsOmittedFields(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"id":"` + testClusterID + `","name":"prod","dataEndpoint":"https://a:4318","labels":{"env":"prod"},"state":"connected"}}`))
	})
	res, err := h.handleUpdateCollectorCluster(testCtx(), makeToolRequest("signoz_update_collector_cluster", map[string]any{"id": testClusterID, "name": "prod-eu"}))
	assertSuccess(t, res, err)
	want := map[string]any{"name": "prod-eu", "dataEndpoint": "https://a:4318", "labels": map[string]any{"env": "prod"}}
	if got := requests()[1]; got.Method != http.MethodPut || !reflect.DeepEqual(requestBody(t, got), want) {
		t.Fatalf("got %s %s, want PUT %v", got.Method, got.Body, want)
	}
}

func TestApplyCollectorCluster_SendsTheVersionToRestoreOnce(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	res, err := h.handleApplyCollectorCluster(testCtx(), makeToolRequest("signoz_apply_collector_cluster", map[string]any{"id": testClusterID, "version": 3}))
	assertCode(t, res, err, CodeUpstreamError)
	got := requests()
	if len(got) != 1 || got[0].Path != "/api/v1/collectors/clusters/"+testClusterID+"/versions" || got[0].Body != `{"version":3}` {
		t.Fatalf("unexpected requests %+v", got)
	}
}

func TestUpdateCollectorSource_MergesSpec(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"id":"` + testSourceID + `","name":"redis","enabled":false,"clusterIds":["` + testClusterID + `"],"yaml":"y",
			"spec":{"targets":["redis:9121"],"scrapeInterval":"30s","scrapeTimeout":"5s"}}}`))
	})
	call := func(spec any) (*mcp.CallToolResult, error) {
		return h.handleUpdateCollectorSource(testCtx(), makeToolRequest("signoz_update_collector_source", map[string]any{"id": testSourceID, "spec": spec}))
	}
	res, err := call(map[string]any{"scrapeInterval": "15s", "scrapeTimeout": nil})
	assertSuccess(t, res, err)
	want := map[string]any{
		"name": "redis", "enabled": false, "clusterIds": []any{testClusterID},
		"spec": map[string]any{"targets": []any{"redis:9121"}, "scrapeInterval": "15s"},
	}
	if got := requestBody(t, requests()[1]); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	res, err = call(map[string]any{"interval": "15s"})
	assertCode(t, res, err, CodeValidationFailed)
}

func TestCollectorPipelines_RejectRulesThatSigNozWouldMisread(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	for name, rule := range map[string]map[string]any{
		"misspelled condition": {"type": "drop_log", "service": "web", "bodymatch": "health"},
		"other signal":         {"type": "drop_span", "service": "web"},
		"other signal's field": {"type": "drop_log", "nameMatch": "GET"},
	} {
		t.Run(name, func(t *testing.T) {
			res, err := h.handleCreateCollectorPipeline(testCtx(), makeToolRequest("signoz_create_collector_pipeline", map[string]any{
				"signal": "logs", "name": "noise", "allClusters": true, "rules": []any{rule},
			}))
			assertCode(t, res, err, CodeValidationFailed)
		})
	}
	if len(requests()) != 0 {
		t.Fatalf("invalid rules reached SigNoz: %+v", requests())
	}
}

func TestCreateCollectorPipeline_NeedsAnExplicitClusterChoice(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"status":"success","data":{"id":"` + testPipelineID + `"}}`))
	})
	call := func(extra map[string]any) (*mcp.CallToolResult, error) {
		args := map[string]any{"signal": "metrics", "name": "cheap", "rules": `[{"type":"drop_metric","match":"go_.*"}]`}
		for key, value := range extra {
			args[key] = value
		}
		return h.handleCreateCollectorPipeline(testCtx(), makeToolRequest("signoz_create_collector_pipeline", args))
	}
	res, err := call(nil)
	assertCode(t, res, err, CodeValidationFailed)
	res, err = call(map[string]any{"allClusters": "true", "clusterIds": []any{testClusterID}})
	assertCode(t, res, err, CodeValidationFailed)

	res, err = call(map[string]any{"clusterIds": []any{testClusterID}})
	if out := assertSuccess(t, res, err); !strings.Contains(out["notes"].([]any)[0].(string), "signoz_apply_collector_cluster") {
		t.Fatalf("result does not say that an apply is needed: %v", out)
	}
	want := map[string]any{
		"signal": "metrics", "name": "cheap", "enabled": true, "allClusters": false, "clusterIds": []any{testClusterID},
		"metricRules": []any{map[string]any{"type": "drop_metric", "match": "go_.*"}},
	}
	if got := requestBody(t, requests()[0]); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestUpdateCollectorPipeline(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(savedLogPipelines)) })
	call := func(args map[string]any) (*mcp.CallToolResult, error) {
		args["id"] = testPipelineID
		return h.handleUpdateCollectorPipeline(testCtx(), makeToolRequest("signoz_update_collector_pipeline", args))
	}

	res, err := call(map[string]any{"enabled": false})
	assertSuccess(t, res, err)
	if got := requests(); len(got) != 1 || got[0].Method != http.MethodPatch || got[0].Body != `{"enabled":false}` {
		t.Fatalf("turning a pipeline off must change nothing else, got %+v", got)
	}

	res, err = call(map[string]any{"description": "new", "signal": "logs"})
	assertSuccess(t, res, err)
	want := map[string]any{
		"name": "noise", "description": "new", "enabled": true, "allClusters": false, "clusterIds": []any{testClusterID},
		"logRules": []any{map[string]any{"type": "drop_log", "service": "web"}},
	}
	if got := requests()[2]; got.Method != http.MethodPut || !reflect.DeepEqual(requestBody(t, got), want) {
		t.Fatalf("got %s %s, want PUT %v", got.Method, got.Body, want)
	}

	res, err = call(map[string]any{"description": "new"})
	assertCode(t, res, err, CodeValidationFailed)
}

func TestPreviewCollectorPipeline(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(savedLogPipelines))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"beforeCount":2,"afterCount":1,"droppedCount":1,"diffs":[],"generatedYaml":"y","notes":["older"]}}`))
	})
	call := func(args map[string]any) (*mcp.CallToolResult, error) {
		return h.handlePreviewCollectorPipeline(testCtx(), makeToolRequest("signoz_preview_collector_pipeline", args))
	}

	res, err := call(map[string]any{"signal": "logs", "id": testPipelineID, "timeRange": "1h"})
	out := assertSuccess(t, res, err)
	if out["droppedCount"] != float64(1) || out["generatedYaml"] != nil || !reflect.DeepEqual(out["notes"], []any{"older"}) {
		t.Fatalf("unexpected preview %v", out)
	}
	want := map[string]any{
		"window": "1h", "limit": float64(10), "clusterIds": []any{testClusterID},
		"pipeline": map[string]any{"id": testPipelineID, "name": "noise"},
		"rules":    []any{map[string]any{"type": "drop_log", "service": "web"}},
	}
	if got := requests()[1]; got.Path != "/api/v1/collectors/preview/logs" || !reflect.DeepEqual(requestBody(t, got), want) {
		t.Fatalf("got %s %s, want %v", got.Path, got.Body, want)
	}

	for name, args := range map[string]map[string]any{
		"nothing to test":   {"signal": "logs"},
		"filter on metrics": {"signal": "metrics", "filter": "a = 'b'", "rules": []any{map[string]any{"type": "drop_metric", "match": "x"}}},
		"unknown window":    {"signal": "logs", "id": testPipelineID, "timeRange": "2d"},
		"large limit":       {"signal": "logs", "id": testPipelineID, "limit": 51},
	} {
		t.Run(name, func(t *testing.T) {
			res, err := call(args)
			assertCode(t, res, err, CodeValidationFailed)
		})
	}
}

func TestReorderCollectorPipelines_AcceptsNoContent(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	res, err := h.handleReorderCollectorPipelines(testCtx(), makeToolRequest("signoz_reorder_collector_pipelines", map[string]any{"signal": "traces", "ids": []any{testPipelineID}}))
	assertSuccess(t, res, err)
	if got := requests()[0]; got.Method != http.MethodPut || got.Path != "/api/v1/collectors/pipelines/order" {
		t.Fatalf("unexpected request %+v", got)
	}
}

func TestImportCollectorSettings_SavesOnlyAfterADryRun(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"saved":false,"changes":[],"revision":"r1"}}`))
	})
	call := func(args map[string]any) (*mcp.CallToolResult, error) {
		args["yaml"] = "version: 1"
		return h.handleImportCollectorSettings(testCtx(), makeToolRequest("signoz_import_collector_settings", args))
	}
	res, err := call(map[string]any{})
	assertSuccess(t, res, err)
	if got := requestBody(t, requests()[0]); got["dryRun"] != true {
		t.Fatalf("import must be a dry run by default, got %v", got)
	}
	res, err = call(map[string]any{"dryRun": false})
	assertCode(t, res, err, CodeValidationFailed)
	res, err = call(map[string]any{"dryRun": "false", "revision": "r1"})
	assertSuccess(t, res, err)
	if got := requestBody(t, requests()[1]); got["dryRun"] != false || got["revision"] != "r1" {
		t.Fatalf("unexpected body %v", got)
	}
}

func TestCreateCollectorSecret_NeverEchoesTheValue(t *testing.T) {
	h, _ := newAIToolsHandler(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"name":"redis","hasValue":true}}`))
	})
	call := func(kind, value string) (*mcp.CallToolResult, error) {
		return h.handleCreateCollectorSecret(testCtx(), makeToolRequest("signoz_create_collector_secret", map[string]any{"name": "redis", "kind": kind, "fileName": "redis", "value": value}))
	}
	res, err := call("ui", "hunter2")
	assertSuccess(t, res, err)
	if strings.Contains(textContent(t, res), "hunter2") {
		t.Fatal("result has the secret value")
	}
	res, err = call("k8s", "hunter2")
	assertCode(t, res, err, CodeValidationFailed)
	res, err = call("ui", "")
	assertCode(t, res, err, CodeValidationFailed)
}
