package tools

import (
	"context"

	"github.com/SigNoz/signoz-mcp-server/internal/client"
	mcp "github.com/SigNoz/signoz-mcp-server/internal/mcpcontract"
)

const collectorSecretValueWarning = "The value passes through this conversation. Use it only when the user gave it for this purpose, never invent one, and do not repeat it."

func (h *Handler) RegisterCollectorSettingsHandlers(s *mcp.Server) {
	search := mcp.WithString("searchContext", mcp.Description(searchContextParamDescription))
	id := mcp.WithString("id", mcp.Required(), mcp.Description("Secret UUID from signoz_list_collector_secrets."))

	h.addTool(s, mcp.NewTool("signoz_list_collector_secrets", "List collector secrets",
		withReadOnlyToolAnnotations(), search,
		mcp.WithDescription("List the names, kinds and files of the secrets that scrape sources can use, and which sources use them. SigNoz never returns values. Needs SigNoz Community Plus and an admin key."),
	), h.handleListCollectorSecrets)
	h.addTool(s, mcp.NewTool("signoz_create_collector_secret", "Create a collector secret",
		withCreateToolAnnotations(), search,
		mcp.WithString("name", mcp.Required(), mcp.Description("Unique secret name, used as secretName in a source.")),
		mcp.WithString("kind", mcp.Required(), mcp.Enum("k8s", "ui"), mcp.Description("k8s names a file that a Kubernetes Secret mounts in the collector and holds no value. ui stores an encrypted value in SigNoz.")),
		mcp.WithString("fileName", mcp.Required(), mcp.Description("Plain file name of the secret in the collector, such as redis-token.")),
		mcp.WithString("value", mcp.Description("Value of a ui secret. "+collectorSecretValueWarning)),
		mcp.WithDescription("Add a secret for the authentication of a scrape source. Prefer kind k8s, which keeps the value out of this conversation. A ui value can also be entered in SigNoz under Settings > Collectors."),
	), h.handleCreateCollectorSecret)
	h.addTool(s, mcp.NewTool("signoz_update_collector_secret", "Replace a collector secret value",
		withUpdateToolAnnotations(), search, id,
		mcp.WithString("value", mcp.Required(), mcp.Description("New value. "+collectorSecretValueWarning)),
		mcp.WithDescription("Replace the value of a ui secret. The old value cannot be read back, and sources that use the secret authenticate with the new one."),
	), h.handleUpdateCollectorSecret)
	h.addTool(s, mcp.NewTool("signoz_delete_collector_secret", "Delete a collector secret",
		withDeleteToolAnnotations(), search, id,
		mcp.WithDescription("Permanently delete a collector secret that no source uses. SigNoz refuses while a source still names it."),
	), h.handleDeleteCollectorSecret)
	h.addTool(s, mcp.NewTool("signoz_export_collector_settings", "Export collector settings",
		withReadOnlyToolAnnotations(), search,
		mcp.WithString("signal", mcp.Enum(collectorSignals...), mcp.Description("Only export the pipelines of this signal. Omit for clusters, secret names, sources and all pipelines.")),
		mcp.WithDescription("Return the collector settings as YAML for a backup or another SigNoz server. Secret values and cluster tokens are left out. Import it with signoz_import_collector_settings. Needs SigNoz Community Plus and an admin key."),
	), h.handleExportCollectorSettings)
	h.addTool(s, mcp.NewTool("signoz_import_collector_settings", "Import collector settings",
		withUpdateToolAnnotations(), search,
		mcp.WithString("yaml", mcp.Required(), mcp.Description("YAML from signoz_export_collector_settings.")),
		mcp.WithString("dryRun", mcp.DefaultString("true"), boolOrStringType(), mcp.Description("true (default) only returns the changes. false saves them and needs revision.")),
		mcp.WithString("revision", mcp.Description("revision from the dry run of the same import. SigNoz refuses to save when the settings changed since.")),
		mcp.WithObject("clusters", openObject(), mcp.Description(`Map a cluster name of the file to one that exists here. Example: {"staging":"prod"}.`)),
		mcp.WithObject("secretValues", openObject(), mcp.Description("Values by name for the missingSecrets of the dry run. "+collectorSecretValueWarning)),
		mcp.WithDescription("Add what is new in an exported file and change what has the same name. Nothing is deleted. Run it once with dryRun, show the user changes, missingClusters and missingSecrets, then save with the returned revision. Collectors get the settings after signoz_apply_collector_cluster."),
	), h.handleImportCollectorSettings)
}

func (h *Handler) handleListCollectorSecrets(ctx context.Context, _ mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.ListCollectorSecrets(ctx)
	return collectorResult("secrets", raw, err), nil
}

func (h *Handler) handleCreateCollectorSecret(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "name", "kind", "fileName", "value"); failure != nil {
		return failure, nil
	}
	for _, name := range []string{"name", "kind", "fileName"} {
		if _, failure := requireStringArg(args, name); failure != nil {
			return failure, nil
		}
	}
	value, failure := optionalStringArg(args, "value")
	if failure != nil {
		return failure, nil
	}
	switch args["kind"] {
	case "ui":
		if value == "" {
			return validationError("value", "set it for a ui secret, or ask the user to add the secret in SigNoz under Settings > Collectors"), nil
		}
	case "k8s":
		if value != "" {
			return validationError("value", "remove it, because a k8s secret keeps its value in Kubernetes"), nil
		}
	default:
		return validationError("kind", "choose k8s or ui"), nil
	}
	body, failure := encodeCollectorBody(pick(args, "name", "kind", "fileName", "value"))
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.CreateCollectorSecret(ctx, body)
	return collectorResult("secret", raw, err), nil
}

func (h *Handler) handleUpdateCollectorSecret(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "id", "value"); failure != nil {
		return failure, nil
	}
	id, failure := managementID(args, "id")
	if failure != nil {
		return failure, nil
	}
	if _, failure := requireStringArg(args, "value"); failure != nil {
		return failure, nil
	}
	body, failure := encodeCollectorBody(pick(args, "value"))
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.ReplaceCollectorSecret(ctx, id, body)
	return collectorResult("secret", raw, err), nil
}

func (h *Handler) handleDeleteCollectorSecret(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	return h.deleteCollectorRecord(ctx, req, func(c client.Client, id string) error { return c.DeleteCollectorSecret(ctx, id) })
}

func (h *Handler) handleExportCollectorSettings(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	signal := ""
	if stringValue(args["signal"]) != "" {
		var failure *mcp.CallToolResult
		if signal, failure = collectorSignalArg(args); failure != nil {
			return failure, nil
		}
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.ExportCollectorSettings(ctx, signal)
	if err != nil {
		return collectorError(err), nil
	}
	settings, failure := decodeCollectorData[map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	return collectorResultOf(settings), nil
}

func (h *Handler) handleImportCollectorSettings(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args := req.GetArguments()
	if failure := managementFields(args, "yaml", "dryRun", "revision", "clusters", "secretValues"); failure != nil {
		return failure, nil
	}
	if _, failure := requireStringArg(args, "yaml"); failure != nil {
		return failure, nil
	}
	dryRun, present, err := parseBoolArg(args, "dryRun")
	if err != nil {
		return validationResult(err.Error()), nil
	}
	dryRun = dryRun || !present
	body := map[string]any{"dryRun": dryRun}
	if failure := copyStringArgs(args, body, "yaml", "revision"); failure != nil {
		return failure, nil
	}
	if !dryRun && stringValue(body["revision"]) == "" {
		return validationError("revision", "run the import with dryRun first and pass the revision it returns"), nil
	}
	for _, name := range []string{"clusters", "secretValues"} {
		if failure := copyStringMapArg(args, body, name); failure != nil {
			return failure, nil
		}
	}
	encoded, failure := encodeCollectorBody(body)
	if failure != nil {
		return failure, nil
	}
	upstream, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}
	raw, err := upstream.ImportCollectorSettings(ctx, encoded)
	if err != nil {
		return collectorError(err), nil
	}
	result, failure := decodeCollectorData[map[string]any](raw)
	if failure != nil {
		return failure, nil
	}
	if saved, _ := result["saved"].(bool); saved {
		return collectorResultOf(result, collectorApplyNote), nil
	}
	return collectorResultOf(result, "Nothing was saved."), nil
}
