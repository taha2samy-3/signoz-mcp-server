package tools

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/SigNoz/signoz-mcp-server/internal/client"
	mcp "github.com/SigNoz/signoz-mcp-server/internal/mcpcontract"
)

const (
	collectorPipelineIDDescription = "Pipeline UUID from signoz_list_collector_pipelines."
	defaultCollectorPreviewLimit   = 10
	maxCollectorPreviewLimit       = 50
)

type collectorRuleSet struct {
	key    string
	types  []string
	fields []string
}

var (
	collectorSignals         = []string{"logs", "metrics", "traces"}
	collectorAttributeFields = []string{"attribute", "attributeMatch", "attributeMin", "attributeMax"}

	collectorRuleSets = map[string]collectorRuleSet{
		"logs": {
			key: "logRules",
			types: []string{
				"drop_log", "keep_log", "sample_log", "hide_data", "redact_attribute", "parse_json", "parse_regex",
				"set_attribute", "rename_attribute", "remove_attribute",
			},
			fields: append([]string{"type", "service", "bodyMatch", "belowSeverity", "samplePercent", "data", "pattern", "key", "target", "value"}, collectorAttributeFields...),
		},
		"metrics": {
			key:    "metricRules",
			types:  []string{"drop_metric", "keep_metric", "drop_label", "keep_label", "rename_label", "set_label"},
			fields: []string{"type", "match", "label", "target", "value"},
		},
		"traces": {
			key: "traceRules",
			types: []string{
				"drop_span", "keep_span", "tail_sample", "redact_attribute", "set_attribute", "rename_attribute", "remove_attribute",
			},
			fields: append([]string{"type", "service", "nameMatch", "key", "target", "value", "keepErrors", "minDurationMs", "samplePercent"}, collectorAttributeFields...),
		},
	}
)

func collectorRulesField(description string, opts ...mcp.PropertyOption) mcp.ToolOption {
	text := func(description string) map[string]any {
		return map[string]any{"type": "string", "description": description}
	}
	number := func(description string) map[string]any {
		return map[string]any{"type": "number", "description": description}
	}
	var types []string
	for _, signal := range collectorSignals {
		for _, name := range collectorRuleSets[signal].types {
			if !slices.Contains(types, name) {
				types = append(types, name)
			}
		}
	}
	item := map[string]any{
		"type": "object", "required": []string{"type"}, "additionalProperties": false,
		"properties": map[string]any{
			"type": map[string]any{"type": "string", "enum": types, "description": "logs: drop_log, keep_log, sample_log, hide_data, parse_json, parse_regex. metrics: drop_metric, keep_metric and the *_label rules. traces: drop_span, keep_span, tail_sample. logs and traces: the *_attribute rules."},

			"service":        text("logs, traces: exact service.name to match."),
			"bodyMatch":      text("logs: regex the log text must match."),
			"belowSeverity":  text("logs: match logs less severe than DEBUG, INFO, WARN or ERROR."),
			"nameMatch":      text("traces: regex the span name must match."),
			"match":          text("metrics: regex the metric name must match. Required by drop_metric and keep_metric. Not for keep_label."),
			"attribute":      text("logs, traces: attribute the log or span must have."),
			"attributeMatch": text("Regex the value of attribute must match."),
			"attributeMin":   number("Lowest value of attribute to match, inclusive."),
			"attributeMax":   number("Highest value of attribute to match, inclusive."),

			"samplePercent": number("sample_log: percent of matching logs to keep, between 0 and 100. tail_sample: percent of ordinary traces to keep."),
			"keepErrors":    map[string]any{"type": "boolean", "description": "tail_sample: keep every trace with an error."},
			"minDurationMs": number("tail_sample: keep every trace at least this slow."),
			"data":          text("hide_data: email, card, ipv4, secret or custom. custom needs pattern."),
			"pattern":       text("parse_regex: regex with named groups such as (?P<status>[0-9]+). hide_data custom: regex to mask."),
			"label":         text("metrics: label to change. keep_label: regex of the labels to keep."),
			"key":           text("Attribute to change. parse rules read it, or the log text when it is empty."),
			"target":        text("New name for rename rules."),
			"value":         text("Value for set rules."),
		},
	}
	return mcp.WithArray("rules", append(opts, mcp.Items(item), mcp.Description(description))...)
}

func (h *Handler) RegisterCollectorPipelineHandlers(s *mcp.Server) {
	search := mcp.WithString("searchContext", mcp.Description(searchContextParamDescription))
	id := mcp.WithString("id", mcp.Required(), mcp.Description(collectorPipelineIDDescription))
	signal := func(description string, opts ...mcp.PropertyOption) mcp.ToolOption {
		return mcp.WithString("signal", append(opts, mcp.Enum(collectorSignals...), mcp.Description(description))...)
	}
	enabled := mcp.WithString("enabled", boolOrStringType(), mcp.Description("Whether collectors run the pipeline after the next apply. New pipelines are enabled by default."))
	allClusters := mcp.WithString("allClusters", boolOrStringType(), mcp.Description("true runs the pipeline in every cluster, including future ones. Use either this or clusterIds."))
	clusterIDs := mcp.WithArray("clusterIds", mcp.WithStringItems(), mcp.Description("UUIDs of the clusters that run the pipeline, from signoz_list_collector_clusters. Replaces the whole list."))
	about := mcp.WithString("description", mcp.Description("Why the pipeline exists."))

	h.addTool(s, mcp.NewTool("signoz_list_collector_pipelines", "List collector pipelines",
		withReadOnlyToolAnnotations(), search, signal("Whose pipelines to list.", mcp.Required()),
		mcp.WithDescription("List the rules that managed collectors run on one signal before it reaches SigNoz, in run order, with their state in each cluster. For pipelines that SigNoz runs itself after logs arrive, use signoz_list_log_pipelines. Needs SigNoz Community Plus."),
	), h.handleListCollectorPipelines)
	h.addTool(s, mcp.NewTool("signoz_preview_collector_pipeline", "Preview a collector pipeline",
		withReadOnlyToolAnnotations(), search, signal("Signal the rules work on.", mcp.Required()),
		mcp.WithString("id", mcp.Description("Saved pipeline to test. Omit to test new rules after the saved pipelines.")),
		collectorRulesField("Draft rules in run order. Omit to test the saved rules of id."),
		collectorWindowField(),
		mcp.WithString("limit", intOrStringType(), mcp.DefaultString(fmt.Sprint(defaultCollectorPreviewLimit)), mcp.Description("Samples to return, 1 to 50. Defaults to 10.")),
		mcp.WithString("service", mcp.Description("logs, traces: only read samples of this service.")),
		mcp.WithString("filter", mcp.Description("logs, traces: filter expression for the samples, such as http.route = '/health'.")),
		mcp.WithString("metricName", mcp.Description("metrics: only read samples of this metric.")),
		mcp.WithArray("clusterIds", mcp.WithStringItems(), mcp.Description("Only read data of these clusters. Defaults to the clusters of a saved pipeline, or all.")),
		mcp.WithDescription("Run rules on stored telemetry without saving and return each sample before and after, the rule that changed or dropped it, and how much data goes away. For logs, effect counts all logs of the time range. Saved pipelines of the signal run too, in their order. Use it before signoz_create_collector_pipeline or signoz_update_collector_pipeline."),
	), h.handlePreviewCollectorPipeline)
	h.addTool(s, mcp.NewTool("signoz_create_collector_pipeline", "Create a collector pipeline",
		withCreateToolAnnotations(), search, signal("Signal the rules work on.", mcp.Required()),
		mcp.WithString("name", mcp.Required(), mcp.Description("Unique pipeline name.")), about, enabled, allClusters, clusterIDs,
		collectorRulesField(`Rules in run order. Example for logs: [{"type":"drop_log","service":"web","bodyMatch":"GET /health"},{"type":"hide_data","data":"email"}].`, mcp.Required()),
		mcp.WithDescription("Save rules that drop, sample, redact or reshape logs, metrics or traces in the collectors, after all other pipelines of the signal. Set allClusters or clusterIds. Dropped telemetry never reaches SigNoz, so test the rules with signoz_preview_collector_pipeline first. Collectors run them after signoz_apply_collector_cluster."),
	), h.handleCreateCollectorPipeline)
	h.addTool(s, mcp.NewTool("signoz_update_collector_pipeline", "Update a collector pipeline",
		withUpdateToolAnnotations(), search, id, signal("Signal of the pipeline. Required unless only enabled changes."),
		mcp.WithString("name", mcp.Description("New pipeline name.")), about, enabled, allClusters, clusterIDs,
		collectorRulesField("All rules in run order. They replace the saved rules, so start from signoz_list_collector_pipelines."),
		mcp.WithDescription("Change a collector pipeline, or turn it on or off with enabled alone. Omitted fields keep their value. Test new rules with signoz_preview_collector_pipeline first. Collectors get the change after signoz_apply_collector_cluster."),
	), h.handleUpdateCollectorPipeline)
	h.addTool(s, mcp.NewTool("signoz_delete_collector_pipeline", "Delete a collector pipeline",
		withDeleteToolAnnotations(), search, id,
		mcp.WithDescription("Permanently delete a collector pipeline. Collectors stop running it after signoz_apply_collector_cluster, and data it dropped arrives again. To pause it, set enabled to false with signoz_update_collector_pipeline."),
	), h.handleDeleteCollectorPipeline)
	h.addTool(s, mcp.NewTool("signoz_reorder_collector_pipelines", "Reorder collector pipelines",
		withUpdateToolAnnotations(), search, signal("Whose pipelines to reorder.", mcp.Required()),
		mcp.WithArray("ids", mcp.Required(), mcp.WithStringItems(), mcp.Description("UUIDs of every pipeline of the signal, first to run first.")),
		mcp.WithDescription("Set the order in which the collector pipelines of a signal run. Each pipeline gets the output of the one before, so the order can change results. Collectors get the change after signoz_apply_collector_cluster."),
	), h.handleReorderCollectorPipelines)
}

func collectorSignalArg(args map[string]any) (string, *mcp.CallToolResult) {
	signal, _ := args["signal"].(string)
	if !slices.Contains(collectorSignals, signal) {
		return "", validationError("signal", "choose logs, metrics or traces")
	}
	return signal, nil
}

// SigNoz ignores unknown rule fields, so a misspelled condition would widen a drop rule.
func collectorRulesArg(args map[string]any, signal string) ([]map[string]any, *mcp.CallToolResult) {
	var rules []map[string]any
	present, err := decodeJSONArg("rules", args["rules"], &rules)
	if err != nil {
		return nil, validationError("rules", "use an array of rule objects")
	}
	if !present {
		return nil, nil
	}
	set := collectorRuleSets[signal]
	for i, rule := range rules {
		kind, _ := rule["type"].(string)
		if !slices.Contains(set.types, kind) {
			return nil, validationErrorf("rules", "rule %d: type %q is not for %s. Use one of %s", i+1, kind, signal, strings.Join(set.types, ", "))
		}
		for _, name := range slices.Sorted(maps.Keys(rule)) {
			if !slices.Contains(set.fields, name) {
				return nil, validationErrorf("rules", "rule %d: remove %q, which %s rules do not have. Use only %s", i+1, name, signal, strings.Join(set.fields, ", "))
			}
		}
	}
	if rules == nil {
		rules = []map[string]any{}
	}
	return rules, nil
}

func listCollectorPipelines(ctx context.Context, upstream client.Client, signal string) ([]map[string]any, *mcp.CallToolResult) {
	raw, err := upstream.ListCollectorPipelines(ctx, signal)
	if err != nil {
		return nil, collectorError(err)
	}
	return decodeCollectorData[[]map[string]any](raw)
}

func findCollectorPipeline(ctx context.Context, upstream client.Client, signal, id string) (map[string]any, *mcp.CallToolResult) {
	pipelines, failure := listCollectorPipelines(ctx, upstream, signal)
	if failure != nil {
		return nil, failure
	}
	for _, pipeline := range pipelines {
		if pipeline["id"] == id {
			return pipeline, nil
		}
	}
	return nil, errorWithCode(CodeNotFound, fmt.Sprintf("No %s pipeline has this id. Check signal and the ids in signoz_list_collector_pipelines.", signal))
}

func (h *Handler) handleListCollectorPipelines(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	signal, failure := collectorSignalArg(req.GetArguments())
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	pipelines, failure := listCollectorPipelines(ctx, upstream, signal)
	if failure != nil {
		return failure, nil
	}
	return collectorResultOf(map[string]any{"pipelines": pipelines}), nil
}

func (h *Handler) handlePreviewCollectorPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "signal", "id", "rules", "timeRange", "limit", "service", "filter", "metricName", "clusterIds"); failure != nil {
		return failure, nil
	}
	signal, failure := collectorSignalArg(args)
	if failure != nil {
		return failure, nil
	}
	rules, failure := collectorRulesArg(args, signal)
	if failure != nil {
		return failure, nil
	}
	id := ""
	if stringValue(args["id"]) != "" {
		if id, failure = managementID(args, "id"); failure != nil {
			return failure, nil
		}
	}
	if rules == nil && id == "" {
		return validationError("rules", "set rules to test new ones, or id to test a saved pipeline"), nil
	}
	window, failure := collectorWindowArg(args)
	if failure != nil {
		return failure, nil
	}
	limit, present, err := parseOptionalIntArg(args, "limit")
	if err != nil || present && (limit < 1 || limit > maxCollectorPreviewLimit) {
		return validationErrorf("limit", "use 1 to %d", maxCollectorPreviewLimit), nil
	}
	if !present {
		limit = defaultCollectorPreviewLimit
	}
	body := map[string]any{"window": window, "limit": limit}
	sampleFields, otherFields := []string{"service", "filter"}, []string{"metricName"}
	if signal == "metrics" {
		sampleFields, otherFields = otherFields, sampleFields
	}
	for _, name := range otherFields {
		if stringValue(args[name]) != "" {
			return validationErrorf(name, "remove it, because %s samples are chosen by %s", signal, strings.Join(sampleFields, " and ")), nil
		}
	}
	if failure := copyStringArgs(args, body, sampleFields...); failure != nil {
		return failure, nil
	}
	if failure := copyIDListArg(args, body, "clusterIds"); failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	body["pipeline"] = map[string]any{"name": "New pipeline"}
	if id != "" {
		saved, failure := findCollectorPipeline(ctx, upstream, signal, id)
		if failure != nil {
			return failure, nil
		}
		body["pipeline"] = pick(saved, "id", "name")
		if all, _ := saved["allClusters"].(bool); !all && body["clusterIds"] == nil {
			body["clusterIds"] = saved["clusterIds"]
		}
		if rules == nil {
			body["rules"] = saved[collectorRuleSets[signal].key]
		}
	}
	if rules != nil {
		body["rules"] = rules
	}
	encoded, failure := encodeCollectorBody(body)
	if failure != nil {
		return failure, nil
	}
	raw, err := upstream.PreviewCollectorPipeline(ctx, signal, encoded)
	if err != nil {
		return collectorError(err), nil
	}
	preview, failure := decodeCollectorData[map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	if message := stringValue(preview["error"]); message != "" {
		return upstreamResponseError("SigNoz could not run the preview: " + message), nil
	}
	delete(preview, "generatedYaml")
	return collectorResultOf(preview), nil
}

func pipelineBody(args, body map[string]any, signal string) ([]byte, *mcp.CallToolResult) {
	if failure := copyStringArgs(args, body, "name", "description"); failure != nil {
		return nil, failure
	}
	for _, name := range []string{"enabled", "allClusters"} {
		value, present, err := parseBoolArg(args, name)
		if err != nil {
			return nil, validationResult(err.Error())
		}
		if present {
			body[name] = value
		}
	}
	if args["clusterIds"] != nil {
		if all, _, _ := parseBoolArg(args, "allClusters"); all {
			return nil, validationError("clusterIds", "remove it or set allClusters to false")
		}
		if failure := copyIDListArg(args, body, "clusterIds"); failure != nil {
			return nil, failure
		}
		body["allClusters"] = false
	}
	if all, _ := body["allClusters"].(bool); all {
		body["clusterIds"] = []string{}
	}
	rules, failure := collectorRulesArg(args, signal)
	if failure != nil {
		return nil, failure
	}
	if rules != nil {
		body[collectorRuleSets[signal].key] = rules
	}
	return encodeCollectorBody(body)
}

func (h *Handler) handleCreateCollectorPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "signal", "name", "description", "enabled", "allClusters", "clusterIds", "rules"); failure != nil {
		return failure, nil
	}
	signal, failure := collectorSignalArg(args)
	if failure != nil {
		return failure, nil
	}
	if _, failure := requireStringArg(args, "name"); failure != nil {
		return failure, nil
	}
	if args["rules"] == nil {
		return validationError("rules", "set at least one rule"), nil
	}
	if args["allClusters"] == nil && args["clusterIds"] == nil {
		return validationError("clusterIds", "choose clusters, or set allClusters to true"), nil
	}
	body, failure := pipelineBody(args, map[string]any{"signal": signal, "enabled": true}, signal)
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.CreateCollectorPipeline(ctx, body)
	return collectorResult("pipeline", raw, err, collectorApplyNote), nil
}

func (h *Handler) handleUpdateCollectorPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "id", "signal", "name", "description", "enabled", "allClusters", "clusterIds", "rules"); failure != nil {
		return failure, nil
	}
	id, failure := managementID(args, "id")
	if failure != nil {
		return failure, nil
	}
	enabled, switched, err := parseBoolArg(args, "enabled")
	if err != nil {
		return validationResult(err.Error()), nil
	}
	isSwitchOnly := len(pick(args, "name", "description", "allClusters", "clusterIds", "rules")) == 0
	if isSwitchOnly && !switched {
		return validationResult("Nothing to change. Set name, description, enabled, allClusters, clusterIds or rules."), nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	if isSwitchOnly {
		raw, err := upstream.SwitchCollectorPipeline(ctx, id, enabled)
		return collectorResult("pipeline", raw, err, collectorApplyNote), nil
	}
	signal, failure := collectorSignalArg(args)
	if failure != nil {
		return failure, nil
	}
	current, failure := findCollectorPipeline(ctx, upstream, signal, id)
	if failure != nil {
		return failure, nil
	}
	body, failure := pipelineBody(args, pick(current, "name", "description", "enabled", "allClusters", "clusterIds", collectorRuleSets[signal].key), signal)
	if failure != nil {
		return failure, nil
	}
	raw, err := upstream.UpdateCollectorPipeline(ctx, id, body)
	return collectorResult("pipeline", raw, err, collectorApplyNote), nil
}

func (h *Handler) handleDeleteCollectorPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return h.deleteCollectorRecord(ctx, req, func(c client.Client, id string) error { return c.DeleteCollectorPipeline(ctx, id) }, collectorApplyNote)
}

func (h *Handler) handleReorderCollectorPipelines(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "signal", "ids"); failure != nil {
		return failure, nil
	}
	signal, failure := collectorSignalArg(args)
	if failure != nil {
		return failure, nil
	}
	body := map[string]any{"signal": signal}
	if failure := copyIDListArg(args, body, "ids"); failure != nil {
		return failure, nil
	}
	if ids, _ := body["ids"].([]string); len(ids) == 0 {
		return validationError("ids", "list every pipeline of the signal"), nil
	}
	encoded, failure := encodeCollectorBody(body)
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	if err := upstream.ReorderCollectorPipelines(ctx, encoded); err != nil {
		return collectorError(err), nil
	}
	return collectorResultOf(body, collectorApplyNote), nil
}
