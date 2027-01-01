package tools

import (
	"context"
	"maps"
	"slices"

	"github.com/SigNoz/signoz-mcp-server/internal/client"
	mcp "github.com/SigNoz/signoz-mcp-server/internal/mcpcontract"
)

const collectorSourceIDDescription = "Source UUID from signoz_list_collector_sources."

var (
	collectorWindows    = []string{"15m", "1h", "6h"}
	collectorSpecFields = []string{
		"targets", "metricsPath", "scheme", "scrapeInterval", "scrapeTimeout", "authKind", "secretName",
		"username", "clientId", "tokenUrl", "caFile", "certFile", "keyFile", "labels",
	}
)

func collectorWindowField() mcp.ToolOption {
	return mcp.WithString("timeRange", mcp.Enum(collectorWindows...), mcp.DefaultString("15m"), mcp.Description("How far back to read, ending now: 15m, 1h or 6h. Defaults to 15m."))
}

func collectorWindowArg(args map[string]any) (string, *mcp.CallToolResult) {
	window, failure := optionalStringArg(args, "timeRange")
	if failure != nil {
		return "", failure
	}
	if window != "" && !slices.Contains(collectorWindows, window) {
		return "", validationError("timeRange", "use 15m, 1h or 6h")
	}
	return window, nil
}

func (h *Handler) RegisterCollectorSourceHandlers(s *mcp.Server) {
	search := mcp.WithString("searchContext", mcp.Description(searchContextParamDescription))
	id := mcp.WithString("id", mcp.Required(), mcp.Description(collectorSourceIDDescription))
	enabled := mcp.WithString("enabled", boolOrStringType(), mcp.Description("Whether collectors scrape the source. New sources are enabled by default."))
	clusterIDs := mcp.WithArray("clusterIds", mcp.WithStringItems(), mcp.Description("UUIDs of the clusters whose collectors scrape the source. On update this replaces the whole list."))
	spec := func(opts ...mcp.PropertyOption) mcp.ToolOption {
		return mcp.WithObject("spec", append(opts, openObject(), mcp.Description(
			`Prometheus scrape settings. Example: {"targets":["node-exporter:9100"],"metricsPath":"/metrics","scheme":"http","scrapeInterval":"30s","authKind":"none"}. `+
				"Targets are host:port. Optional: scrapeTimeout and labels. authKind is none, bearer (secretName), basic (username, secretName), oauth2 (clientId, secretName, tokenUrl) or mtls (certFile, keyFile, caFile). "+
				"Name secrets from signoz_list_collector_secrets and never put a secret value here. On update, omitted fields keep their value and null removes one."))...)
	}

	h.addTool(s, mcp.NewTool("signoz_list_collector_sources", "List collector sources",
		withReadOnlyToolAnnotations(), search,
		mcp.WithDescription("List the Prometheus endpoints that managed collectors scrape, with their settings and clusters. To see whether a source delivers metrics, use signoz_get_collector_source. Needs SigNoz Community Plus."),
	), h.handleListCollectorSources)
	h.addTool(s, mcp.NewTool("signoz_get_collector_source", "Check a collector source",
		withReadOnlyToolAnnotations(), search, id, collectorWindowField(),
		mcp.WithString("cluster", mcp.Description("Only check the collectors of the cluster with this name.")),
		mcp.WithDescription("Read one scrape source and test it against stored metrics: which targets are up, scrape duration, sample counts and recent values. Use it to find out why an endpoint sends no metrics."),
	), h.handleGetCollectorSource)
	h.addTool(s, mcp.NewTool("signoz_create_collector_source", "Create a collector source",
		withCreateToolAnnotations(), search, enabled, clusterIDs, spec(mcp.Required()),
		mcp.WithString("name", mcp.Required(), mcp.Description("Unique source name. It becomes the job label of the metrics.")),
		mcp.WithDescription("Add a Prometheus endpoint for the collectors of one or more clusters. SigNoz validates and saves it. Scraping starts after signoz_apply_collector_cluster."),
	), h.handleCreateCollectorSource)
	h.addTool(s, mcp.NewTool("signoz_update_collector_source", "Update a collector source",
		withUpdateToolAnnotations(), search, id, enabled, clusterIDs, spec(),
		mcp.WithString("name", mcp.Description("New source name. It changes the job label of new metrics.")),
		mcp.WithDescription("Change a scrape source. Omitted fields keep their value. Collectors get the change after signoz_apply_collector_cluster."),
	), h.handleUpdateCollectorSource)
	h.addTool(s, mcp.NewTool("signoz_delete_collector_source", "Delete a collector source",
		withDeleteToolAnnotations(), search, id,
		mcp.WithDescription("Permanently delete a scrape source. Collectors stop scraping it after signoz_apply_collector_cluster. Stored metrics stay. To pause a source, set enabled to false with signoz_update_collector_source."),
	), h.handleDeleteCollectorSource)
}

func (h *Handler) handleListCollectorSources(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.ListCollectorSources(ctx)
	if err != nil {
		return collectorError(err), nil
	}
	sources, failure := decodeCollectorData[[]map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	for _, source := range sources {
		delete(source, "yaml")
	}
	return collectorResultOf(map[string]any{"sources": sources}), nil
}

func (h *Handler) handleGetCollectorSource(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	id, failure := managementID(args, "id")
	if failure != nil {
		return failure, nil
	}
	window, failure := collectorWindowArg(args)
	if failure != nil {
		return failure, nil
	}
	cluster, failure := optionalStringArg(args, "cluster")
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.GetCollectorSource(ctx, id)
	if err != nil {
		return collectorError(err), nil
	}
	source, failure := decodeCollectorData[map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	raw, err = upstream.GetCollectorSourceStatus(ctx, id, window, cluster)
	if err != nil {
		return collectorError(err), nil
	}
	status, failure := decodeCollectorData[map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	return collectorResultOf(map[string]any{"source": source, "status": status}), nil
}

func sourceBody(args, body map[string]any) ([]byte, *mcp.CallToolResult) {
	if failure := copyStringArgs(args, body, "name"); failure != nil {
		return nil, failure
	}
	if failure := copyIDListArg(args, body, "clusterIds"); failure != nil {
		return nil, failure
	}
	enabled, present, err := parseBoolArg(args, "enabled")
	if err != nil {
		return nil, validationResult(err.Error())
	}
	if present {
		body["enabled"] = enabled
	}
	var changes map[string]any
	if _, err := decodeJSONArg("spec", args["spec"], &changes); err != nil {
		return nil, validationError("spec", "use an object with scrape settings")
	}
	spec, _ := body["spec"].(map[string]any)
	if spec == nil {
		spec = map[string]any{}
	}
	for _, name := range slices.Sorted(maps.Keys(changes)) {
		if !slices.Contains(collectorSpecFields, name) {
			return nil, validationErrorf("spec", "remove the unknown field %q", name)
		}
		if changes[name] == nil {
			delete(spec, name)
			continue
		}
		spec[name] = changes[name]
	}
	body["spec"] = spec
	return encodeCollectorBody(body)
}

func (h *Handler) handleCreateCollectorSource(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "name", "enabled", "clusterIds", "spec"); failure != nil {
		return failure, nil
	}
	if _, failure := requireStringArg(args, "name"); failure != nil {
		return failure, nil
	}
	if args["spec"] == nil {
		return validationError("spec", "set at least targets"), nil
	}
	body, failure := sourceBody(args, map[string]any{"kind": "prometheus", "clusterIds": []string{}})
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.CreateCollectorSource(ctx, body)
	return collectorResult("source", raw, err, collectorApplyNote), nil
}

func (h *Handler) handleUpdateCollectorSource(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "id", "name", "enabled", "clusterIds", "spec"); failure != nil {
		return failure, nil
	}
	id, failure := managementID(args, "id")
	if failure != nil {
		return failure, nil
	}
	if len(pick(args, "name", "enabled", "clusterIds", "spec")) == 0 {
		return validationResult("Nothing to change. Set name, enabled, clusterIds or spec."), nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.GetCollectorSource(ctx, id)
	if err != nil {
		return collectorError(err), nil
	}
	current, failure := decodeCollectorData[map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	body, failure := sourceBody(args, pick(current, "name", "enabled", "clusterIds", "spec"))
	if failure != nil {
		return failure, nil
	}
	raw, err = upstream.UpdateCollectorSource(ctx, id, body)
	return collectorResult("source", raw, err, collectorApplyNote), nil
}

func (h *Handler) handleDeleteCollectorSource(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return h.deleteCollectorRecord(ctx, req, func(c client.Client, id string) error { return c.DeleteCollectorSource(ctx, id) }, collectorApplyNote)
}
