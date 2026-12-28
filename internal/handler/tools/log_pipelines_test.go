package tools

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestListLogPipelines_ReturnsPipelinesAndDeploymentNote(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/api/v1/logs/pipelines/latest" {
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"version": 4,
					"pipelines": [{"id":"p1","orderId":1,"name":"Nginx","alias":"nginx","enabled":true,"filter":{"op":"AND","items":[]},"config":[]}],
					"history": [{"version":4,"deployStatus":"in_progress"}]
				}
			}`))
			return
		}
		http.NotFound(w, r)
	})

	res, err := h.handleListLogPipelines(testCtx(), makeToolRequest("signoz_list_log_pipelines", map[string]any{}))
	if err != nil || res.IsError {
		t.Fatalf("unexpected error: err=%v res=%v", err, res.Content)
	}
	out := successJSON(t, textContent(t, res))
	if out["version"] != float64(4) {
		t.Fatalf("got version %v, want 4", out["version"])
	}
	notes, _ := out["notes"].([]any)
	if len(notes) == 0 || !strings.Contains(notes[0].(string), "in_progress") {
		t.Fatalf("expected pending deployStatus note, got %v", notes)
	}
	if len(requests()) != 1 || requests()[0].Path != "/api/v1/logs/pipelines/latest" {
		t.Fatalf("unexpected requests: %+v", requests())
	}
}

func TestListLogPipelines_RejectsInvalidVersionAndPropagates403(t *testing.T) {
	h, _ := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(forbiddenBody))
	})

	bad, err := h.handleListLogPipelines(testCtx(), makeToolRequest("signoz_list_log_pipelines", map[string]any{"version": 128}))
	if err != nil || !bad.IsError || resultCode(t, bad) != CodeValidationFailed {
		t.Fatalf("expected validation error for version 128, got err=%v code=%q", err, resultCode(t, bad))
	}

	denied, err := h.handleListLogPipelines(testCtx(), makeToolRequest("signoz_list_log_pipelines", map[string]any{"version": "latest"}))
	if err != nil || !denied.IsError || resultCode(t, denied) != CodePermissionDenied {
		t.Fatalf("expected permission denied for 403, got err=%v code=%q", err, resultCode(t, denied))
	}
}

func TestPreviewLogPipeline_FetchesSamplesConvertsTypesAndDiffs(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v5/query_range":
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"type": "raw",
					"data": {
						"results": [{
							"rows": [{
								"timestamp": "2026-12-28T01:00:00Z",
								"data": {
									"id": "log-1",
									"body": {"msg":"GET /health 200"},
									"severity_text": "",
									"resources_string": {"service.name": "api"},
									"attributes_string": {"env": "prod"},
									"attributes_number": {"status": 200, "latency_ms": 12.5},
									"attributes_bool": {"ok": true}
								}
							}]
						}]
					}
				}
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines/preview":
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"logs": [{
						"timestamp": 1798419600000000000,
						"id": "log-1",
						"body": "{\"msg\":\"GET /health 200\"}",
						"severity_text": "INFO",
						"resources_string": {"service.name": "api"},
						"attributes_string": {"env": "prod", "parsed_method": "GET"},
						"attributes_int": {"status": 200},
						"attributes_float": {"latency_ms": 12.5},
						"attributes_bool": {"ok": true}
					}],
					"collectorLogs": ["warn: sample warning"]
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	})

	draft := []any{
		map[string]any{
			"name":    "Parse HTTP",
			"alias":   "parse-http",
			"enabled": true,
			"config": []any{
				map[string]any{
					"id":    "op1",
					"type":  "regex_parser",
					"regex": `(?P<parsed_method>GET|POST)`,
				},
			},
		},
	}

	res, err := h.handlePreviewLogPipeline(testCtx(), makeToolRequest("signoz_preview_log_pipeline", map[string]any{
		"pipelines": draft,
		"service":   "api",
		"limit":     "1",
	}))
	if err != nil || res.IsError {
		t.Fatalf("unexpected error: err=%v res=%v", err, res.Content)
	}

	var sentPreview map[string]any
	for _, req := range requests() {
		if req.Path == "/api/v1/logs/pipelines/preview" {
			if err := json.Unmarshal([]byte(req.Body), &sentPreview); err != nil {
				t.Fatalf("decode recorded preview body: %v", err)
			}
		}
	}

	sentLogs, _ := sentPreview["logs"].([]any)
	if len(sentLogs) != 1 {
		t.Fatalf("expected 1 converted log sent to preview, got %d", len(sentLogs))
	}
	firstLog := sentLogs[0].(map[string]any)
	if _, ok := firstLog["body"].(string); !ok {
		t.Fatalf("expected stringified body, got %T", firstLog["body"])
	}
	if firstLog["attributes_int"].(map[string]any)["status"] != float64(200) {
		t.Fatalf("expected status=200 in attributes_int, got %v", firstLog["attributes_int"])
	}
	if firstLog["attributes_float"].(map[string]any)["latency_ms"] != float64(12.5) {
		t.Fatalf("expected latency_ms=12.5 in attributes_float, got %v", firstLog["attributes_float"])
	}
	if firstLog["timestamp"].(float64) <= 0 {
		t.Fatalf("expected positive nanosecond timestamp, got %v", firstLog["timestamp"])
	}

	out := successJSON(t, textContent(t, res))
	diffs := out["diffs"].([]any)
	firstDiff := diffs[0].(map[string]any)
	if firstDiff["changed"] != true {
		t.Fatalf("expected changed=true in diff, got %+v", firstDiff)
	}
	changes := firstDiff["changes"].(map[string]any)
	if changes["severity_text"] == nil || changes["attributes_string"] == nil {
		t.Fatalf("expected severity_text and attributes_string diffs, got %+v", changes)
	}
	if len(out["collectorLogs"].([]any)) != 1 {
		t.Fatalf("expected collector warning preserved, got %v", out["collectorLogs"])
	}
}

func TestPreviewLogPipeline_RejectsInvalidOperators(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})

	cases := []struct {
		name string
		op   map[string]any
		want string
	}{
		{"missing named capture group", map[string]any{"id": "op1", "type": "regex_parser", "regex": `(GET|POST)`}, "named capture group"},
		{"non-empty last output", map[string]any{"id": "op1", "type": "remove", "field": "attributes.foo", "output": "op2"}, "empty \"output\""},
		{"bad otel prefix", map[string]any{"id": "op1", "type": "remove", "field": "foo"}, "body, attributes, or resource"},
		{"unsupported type", map[string]any{"id": "op1", "type": "mystery_parser"}, "unsupported type"},
		{"empty trace_parser", map[string]any{"id": "op1", "type": "trace_parser"}, "trace_id, span_id, or trace_flags"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res, err := h.handlePreviewLogPipeline(testCtx(), makeToolRequest("signoz_preview_log_pipeline", map[string]any{
				"pipelines": []any{map[string]any{"name": "P", "alias": "p", "config": []any{tc.op}}},
				"logs":      []any{map[string]any{"body": "hello"}},
			}))
			if err != nil || !res.IsError || resultCode(t, res) != CodeValidationFailed {
				t.Fatalf("expected validation error, got err=%v code=%q res=%v", err, resultCode(t, res), res.Content)
			}
			if !strings.Contains(textContent(t, res), tc.want) {
				t.Fatalf("error %q does not mention %q", textContent(t, res), tc.want)
			}
		})
	}
	if len(requests()) != 0 {
		t.Fatalf("expected invalid drafts to fail before upstream calls, got %+v", requests())
	}
}

func TestApplyLogPipeline_DryRunAndUpsertMergeAndConflict(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/logs/pipelines/latest":
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"version": 2,
					"pipelines": [{"id":"existing-1","orderId":1,"name":"Existing","alias":"existing","description":"keep me","enabled":true,"filter":{"op":"AND","items":[]},"config":[]}],
					"history": [{"version":2,"deployStatus":"deployed"}]
				}
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines/preview":
			_, _ = w.Write([]byte(`{"status":"success","data":{"logs":[{"body":""}],"collectorLogs":[]}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines":
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"version": 3,
					"pipelines": [
						{"id":"new-1","orderId":1,"name":"Existing","alias":"existing","enabled":true},
						{"id":"new-2","orderId":2,"name":"New","alias":"new","enabled":true}
					],
					"history": [{"version":3,"deployStatus":"in_progress"}]
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	})

	// Default dryRun=true does not POST /api/v1/logs/pipelines.
	dry, err := h.handleApplyLogPipeline(testCtx(), makeToolRequest("signoz_apply_log_pipeline", map[string]any{
		"action":   "upsert",
		"pipeline": map[string]any{"name": "New", "alias": "new", "enabled": true, "config": []any{}},
	}))
	if err != nil || dry.IsError {
		t.Fatalf("dryRun failed: err=%v res=%v", err, dry.Content)
	}
	dryOut := successJSON(t, textContent(t, dry))
	if dryOut["dryRun"] != true || len(dryOut["pipelines"].([]any)) != 2 {
		t.Fatalf("expected dryRun=true with 2 merged pipelines, got %+v", dryOut)
	}
	for _, req := range requests() {
		if req.Method == http.MethodPost && req.Path == "/api/v1/logs/pipelines" {
			t.Fatal("dryRun must not POST /api/v1/logs/pipelines")
		}
	}

	// Version conflict returns CodeConflict.
	conflict, err := h.handleApplyLogPipeline(testCtx(), makeToolRequest("signoz_apply_log_pipeline", map[string]any{
		"action":          "disable",
		"pipelineId":      "existing",
		"expectedVersion": "1",
		"dryRun":          false,
	}))
	if err != nil || !conflict.IsError || resultCode(t, conflict) != CodeConflict {
		t.Fatalf("expected conflict error, got err=%v code=%q", err, resultCode(t, conflict))
	}

	// Live upsert merges cleanly without dropping Existing.
	live, err := h.handleApplyLogPipeline(testCtx(), makeToolRequest("signoz_apply_log_pipeline", map[string]any{
		"action":          "upsert",
		"expectedVersion": 2,
		"dryRun":          "false",
		"pipeline":        map[string]any{"name": "New", "alias": "new", "enabled": true, "config": []any{}},
	}))
	if err != nil || live.IsError {
		t.Fatalf("live apply failed: err=%v res=%v", err, live.Content)
	}
	liveOut := successJSON(t, textContent(t, live))
	if liveOut["applied"] != true || liveOut["version"] != float64(3) {
		t.Fatalf("expected applied=true version=3, got %+v", liveOut)
	}
	var postedBody map[string]any
	for _, req := range requests() {
		if req.Method == http.MethodPost && req.Path == "/api/v1/logs/pipelines" {
			if err := json.Unmarshal([]byte(req.Body), &postedBody); err != nil {
				t.Fatalf("decode recorded apply body: %v", err)
			}
		}
	}
	sent, _ := postedBody["pipelines"].([]any)
	if len(sent) != 2 {
		t.Fatalf("expected 2 pipelines posted, got %d (%+v)", len(sent), requests())
	}
}

func TestApplyLogPipeline_UpsertPreservesOmittedFieldsOnDisabledPipeline(t *testing.T) {
	var dryOut map[string]any
	h, _ := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/logs/pipelines/latest":
			_, _ = w.Write([]byte(`{
				"status": "success",
				"data": {
					"version": 5,
					"pipelines": [{
						"id":"disabled-1",
						"orderId":1,
						"name":"Audit Parse",
						"alias":"audit-parse",
						"description":"keep description",
						"enabled":false,
						"filter":{"op":"AND","items":[{"key":{"key":"service.name"},"operator":"=","value":"api"}]},
						"config":[]
					}],
					"history": []
				}
			}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines/preview":
			_, _ = w.Write([]byte(`{"status":"success","data":{"logs":[{"body":""}],"collectorLogs":[]}}`))
		default:
			http.NotFound(w, r)
		}
	})

	res, err := h.handleApplyLogPipeline(testCtx(), makeToolRequest("signoz_apply_log_pipeline", map[string]any{
		"action": "upsert",
		"pipeline": map[string]any{
			"alias":  "audit-parse",
			"config": []any{map[string]any{"id": "op1", "type": "remove", "field": "attributes.tmp"}},
		},
	}))
	if err != nil || res.IsError {
		t.Fatalf("unexpected error: err=%v res=%v", err, res.Content)
	}
	dryOut = successJSON(t, textContent(t, res))
	p := dryOut["pipelines"].([]any)[0].(map[string]any)
	if p["enabled"] != false || p["description"] != "keep description" || p["name"] != "Audit Parse" || p["id"] != "disabled-1" {
		t.Fatalf("upsert clobbered omitted fields: %+v", p)
	}
	items := p["filter"].(map[string]any)["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("upsert clobbered existing filter: %+v", p["filter"])
	}
}

func TestPreviewLogPipeline_UnwrapsSearchLogsEnvelopeAndScalesMicros(t *testing.T) {
	h, requests := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines/preview" {
			_, _ = w.Write([]byte(`{"status":"success","data":{"logs":[],"collectorLogs":[]}}`))
			return
		}
		http.NotFound(w, r)
	})

	res, err := h.handlePreviewLogPipeline(testCtx(), makeToolRequest("signoz_preview_log_pipeline", map[string]any{
		"pipelines": []any{},
		"logs": []any{
			map[string]any{
				"timestamp": 1798419600000000,
				"data": map[string]any{
					"id":                "log-env-1",
					"body":              "hello",
					"attributes_number": map[string]any{"code": 500},
				},
			},
		},
	}))
	if err != nil || res.IsError {
		t.Fatalf("unexpected error: err=%v res=%v", err, res.Content)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(requests()[0].Body), &sent); err != nil {
		t.Fatalf("decode preview request: %v", err)
	}
	sentLog := sent["logs"].([]any)[0].(map[string]any)
	if sentLog["timestamp"] != float64(1798419600000000000) {
		t.Fatalf("expected microsecond timestamp scaled to ns, got %v", sentLog["timestamp"])
	}
	if sentLog["attributes_int"].(map[string]any)["code"] != float64(500) {
		t.Fatalf("expected wrapped attributes_number converted to attributes_int, got %+v", sentLog)
	}
	out := successJSON(t, textContent(t, res))
	if out["droppedCount"] != float64(1) {
		t.Fatalf("expected droppedCount=1 when preview returns empty logs, got %v", out["droppedCount"])
	}
}

func TestRollbackLogPipeline_DryRunAndApply(t *testing.T) {
	var posted bool
	h, _ := newAIToolsHandler(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/logs/pipelines/latest":
			_, _ = w.Write([]byte(`{"status":"success","data":{"version":3,"pipelines":[{"id":"p2","orderId":1,"name":"Broken","alias":"broken","enabled":true,"filter":{"op":"AND","items":[]},"config":[]}],"history":[]}}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/logs/pipelines/1":
			_, _ = w.Write([]byte(`{"status":"success","data":{"version":1,"pipelines":[{"id":"p1","orderId":1,"name":"Good","alias":"good","enabled":true,"filter":{"op":"AND","items":[]},"config":[]}],"history":[]}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines/preview":
			_, _ = w.Write([]byte(`{"status":"success","data":{"logs":[{"body":""}],"collectorLogs":[]}}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/logs/pipelines":
			posted = true
			_, _ = w.Write([]byte(`{"status":"success","data":{"version":4,"pipelines":[{"id":"p3","orderId":1,"name":"Good","alias":"good","enabled":true}],"history":[{"version":4,"deployStatus":"in_progress"}]}}`))
		default:
			http.NotFound(w, r)
		}
	})

	bad, err := h.handleRollbackLogPipeline(testCtx(), makeToolRequest("signoz_rollback_log_pipeline", map[string]any{"version": "latest"}))
	if err != nil || !bad.IsError || resultCode(t, bad) != CodeValidationFailed {
		t.Fatalf("expected validation error for rolling back to latest, got err=%v code=%q", err, resultCode(t, bad))
	}

	dry, err := h.handleRollbackLogPipeline(testCtx(), makeToolRequest("signoz_rollback_log_pipeline", map[string]any{"version": "1"}))
	if err != nil || dry.IsError || posted {
		t.Fatalf("expected clean dryRun rollback without POST, err=%v res=%v posted=%v", err, dry.Content, posted)
	}
	diff := successJSON(t, textContent(t, dry))["diff"].(map[string]any)
	if len(diff["added"].([]any)) != 1 || len(diff["removed"].([]any)) != 1 {
		t.Fatalf("expected added=[Good] removed=[Broken], got %+v", diff)
	}

	live, err := h.handleRollbackLogPipeline(testCtx(), makeToolRequest("signoz_rollback_log_pipeline", map[string]any{"version": 1, "expectedVersion": 3, "dryRun": false}))
	if err != nil || live.IsError || !posted {
		t.Fatalf("expected live rollback POST, err=%v res=%v posted=%v", err, live.Content, posted)
	}
	if successJSON(t, textContent(t, live))["version"] != float64(4) {
		t.Fatalf("expected new version 4, got %s", textContent(t, live))
	}
}
