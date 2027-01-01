package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	signozclient "github.com/SigNoz/signoz-mcp-server/internal/client"
	mcp "github.com/SigNoz/signoz-mcp-server/internal/mcpcontract"
	logpkg "github.com/SigNoz/signoz-mcp-server/pkg/log"
	"github.com/SigNoz/signoz-mcp-server/pkg/querybuilder"
)

func (h *Handler) RegisterLogPipelineHandlers(s *mcp.Server) {
	h.logger.Debug("Registering log pipeline handlers")

	listTool := mcp.NewTool("signoz_list_log_pipelines", "List log pipelines",
		withReadOnlyToolAnnotations(),
		mcp.WithString("searchContext", mcp.Description(searchContextParamDescription)),
		mcp.WithDescription("List configured log ingestion pipelines in run order along with the current configuration version and recent deployment history. Pass version to read an older saved snapshot before rolling back."),
		mcp.WithString("version", intOrStringType(), mcp.Description("Configuration version number to inspect (1 to 127), or 'latest'. Defaults to 'latest'.")),
	)
	h.addTool(s, listTool, h.handleListLogPipelines)

	previewTool := mcp.NewTool("signoz_preview_log_pipeline", "Preview log pipelines on sample logs",
		withReadOnlyToolAnnotations(),
		mcp.WithString("searchContext", mcp.Description(searchContextParamDescription)),
		mcp.WithDescription("Simulate log pipelines in memory against sample logs and return before and after field diffs plus collector warnings and errors. Nothing is saved. Omit logs to fetch recent logs using filter, service, severity, searchText, and timeRange. Omit pipelines to test the currently saved pipelines."),
		mcp.WithArray("pipelines", mcp.Items(map[string]any{"type": "object", "additionalProperties": true}), mcp.Description("Draft pipeline objects to simulate in run order. Omit to simulate the currently saved pipelines.")),
		mcp.WithArray("logs", mcp.Items(map[string]any{"type": "object", "additionalProperties": true}), mcp.Description("Sample log records to simulate against. Omit to fetch recent matching logs from SigNoz.")),
		mcp.WithString("filter", mcp.Description(logsFilterParamDescription)),
		mcp.WithString("service", mcp.Description(searchLogsServiceParamDescription)),
		mcp.WithString("severity", mcp.Description(searchLogsSeverityParamDescription)),
		mcp.WithString("searchText", mcp.Description(logsSearchTextParamDescription)),
		mcp.WithString("timeRange", mcp.DefaultString("1h"), mcp.Description(timeRangeParamDescription("Defaults to '1h'."))),
		mcp.WithString("start", intOrStringType(), mcp.Description(startParamDescription)),
		mcp.WithString("end", intOrStringType(), mcp.Description(endParamDescription)),
		mcp.WithString("limit", mcp.DefaultString(strconv.Itoa(defaultPipelinePreviewLimit)), intOrStringType(), mcp.Description("Number of sample logs to fetch when logs is omitted (1 to 50). Defaults to 5.")),
	)
	h.addTool(s, previewTool, h.handlePreviewLogPipeline)

	applyTool := mcp.NewTool("signoz_apply_log_pipeline", "Apply log pipeline changes",
		withDestructiveNonIdempotentToolAnnotations(),
		mcp.WithString("searchContext", mcp.Description(searchContextParamDescription)),
		mcp.WithDescription("Create, update, enable, disable, delete, reorder, or replace log ingestion pipelines. Always reads the latest configuration version first, validates and runs the collector simulator before publishing, and creates a new version when dryRun is false. Defaults to dryRun=true so callers can inspect the diff and preview safely first."),
		mcp.WithString("action", mcp.DefaultString("upsert"), mcp.Enum("upsert", "enable", "disable", "delete", "reorder", "replace_all"), mcp.Description("Operation to apply: upsert (default), enable, disable, delete, reorder, or replace_all.")),
		mcp.WithObject("pipeline", openObject(), mcp.Description("Single pipeline object for action='upsert'. Matches by id, alias, or name.")),
		mcp.WithArray("pipelines", mcp.Items(map[string]any{"type": "object", "additionalProperties": true}), mcp.Description("Full ordered list of pipeline objects for action='replace_all'.")),
		mcp.WithString("pipelineId", mcp.Description("Target pipeline id, alias, or name for enable, disable, or delete.")),
		mcp.WithArray("orderIds", mcp.WithStringItems(), mcp.Description("Complete ordered list of existing pipeline ids, aliases, or names for action='reorder'.")),
		mcp.WithString("orderId", intOrStringType(), mcp.Description("1-based position to place the upserted pipeline in run order.")),
		mcp.WithString("expectedVersion", intOrStringType(), mcp.Description("Current version expected before applying. Fails with conflict if SigNoz has moved to another version.")),
		mcp.WithString("dryRun", mcp.DefaultString("true"), boolOrStringType(), mcp.Description("When true (default), validates, simulates, and returns the diff without saving.")),
		mcp.WithString("filter", mcp.Description(logsFilterParamDescription)),
		mcp.WithString("service", mcp.Description(searchLogsServiceParamDescription)),
		mcp.WithString("timeRange", mcp.DefaultString("1h"), mcp.Description(timeRangeParamDescription("Used when fetching sample logs to preview the change. Defaults to '1h'."))),
		mcp.WithString("limit", mcp.DefaultString("0"), intOrStringType(), mcp.Description("Sample log count to fetch and simulate before applying (0 skips live log fetch, max 50).")),
	)
	h.addTool(s, applyTool, h.handleApplyLogPipeline)

	rollbackTool := mcp.NewTool("signoz_rollback_log_pipeline", "Roll back log pipelines to a saved version",
		withDestructiveNonIdempotentToolAnnotations(),
		mcp.WithString("searchContext", mcp.Description(searchContextParamDescription)),
		mcp.WithDescription("Restore log pipelines from an earlier saved configuration version as a new version so history stays intact. Defaults to dryRun=true to inspect the diff before publishing."),
		mcp.WithString("version", mcp.Required(), intOrStringType(), mcp.Description("Saved configuration version number to restore (1 to 127).")),
		mcp.WithString("expectedVersion", intOrStringType(), mcp.Description("Current latest version expected before rolling back. Fails with conflict if another change landed.")),
		mcp.WithString("dryRun", mcp.DefaultString("true"), boolOrStringType(), mcp.Description("When true (default), returns the diff without publishing the rollback.")),
	)
	h.addTool(s, rollbackTool, h.handleRollbackLogPipeline)
}

func (h *Handler) handleListLogPipelines(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, errResult := requireArgsMap(req.Params.Arguments)
	if errResult != nil {
		return errResult, nil
	}
	version, _, err := parsePipelineVersionArg(args, "version")
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}
	normalized, err := signozclient.NormalizeLogPipelineVersion(version)
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}

	h.logger.DebugContext(ctx, "Tool called: signoz_list_log_pipelines", slog.String("version", normalized))

	client, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}

	state, errResult := h.fetchLogPipelineState(ctx, client, normalized)
	if errResult != nil {
		return errResult, nil
	}

	notes := buildPipelineStatusNotes(state)
	return jsonStructuredResult(map[string]any{
		"requestedVersion": normalized,
		"version":          state.Version,
		"pipelines":        state.Pipelines,
		"history":          state.History,
		"notes":            notes,
	})
}

func (h *Handler) handlePreviewLogPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, errResult := requireArgsMap(req.Params.Arguments)
	if errResult != nil {
		return errResult, nil
	}

	drafts, providedPipelines, err := parseMapSliceArg(args["pipelines"], "pipelines")
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}
	providedLogsSlice, providedLogs, err := parseMapSliceArg(args["logs"], "logs")
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}

	client, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}

	pipelineSource := "provided"
	currentVersion := 0
	pipelinesToPreview := drafts
	if !providedPipelines {
		pipelineSource = "saved"
		state, errResult := h.fetchLogPipelineState(ctx, client, "latest")
		if errResult != nil {
			return errResult, nil
		}
		currentVersion = state.Version
		pipelinesToPreview = state.Pipelines
	} else {
		for i, p := range pipelinesToPreview {
			normalizePipelineDefaults(p, i+1)
			if err := validatePipeline(p, i); err != nil {
				return errorWithCode(CodeValidationFailed, err.Error()), nil
			}
		}
	}

	var sampleLogs []map[string]any
	sampleSource := "provided"
	var notes []string
	if providedLogs {
		sampleLogs = make([]map[string]any, 0, len(providedLogsSlice))
		for _, rawLog := range providedLogsSlice {
			sampleLogs = append(sampleLogs, normalizeProvidedLog(rawLog))
		}
	} else {
		sampleSource = "fetched"
		fetched, fetchNotes, errResult := h.fetchSampleLogsForPipeline(ctx, client, args, defaultPipelinePreviewLimit)
		if errResult != nil {
			return errResult, nil
		}
		sampleLogs = fetched
		notes = append(notes, fetchNotes...)
	}

	if len(sampleLogs) == 0 {
		notes = append(notes, "No sample logs matched; preview did not run the collector simulator. Widen timeRange, relax filters, or pass logs directly.")
		return jsonStructuredResult(map[string]any{
			"version":        currentVersion,
			"pipelineSource": pipelineSource,
			"sampleSource":   sampleSource,
			"sampleCount":    0,
			"droppedCount":   0,
			"collectorLogs":  []string{},
			"diffs":          []logRecordDiff{},
			"beforeLogs":     []map[string]any{},
			"afterLogs":      []map[string]any{},
			"notes":          notes,
		})
	}

	h.logger.DebugContext(ctx, "Tool called: signoz_preview_log_pipeline",
		slog.String("pipelineSource", pipelineSource),
		slog.String("sampleSource", sampleSource),
		slog.Int("samples", len(sampleLogs)))

	afterLogs, collectorLogs, errResult := h.runPipelinePreview(ctx, client, pipelinesToPreview, sampleLogs)
	if errResult != nil {
		return errResult, nil
	}

	diffs, dropped := diffLogRecords(sampleLogs, afterLogs)
	if dropped > 0 {
		notes = append(notes, fmt.Sprintf("%d sample log(s) were dropped by the simulated pipelines.", dropped))
	}
	if len(collectorLogs) > 0 {
		notes = append(notes, fmt.Sprintf("Collector simulator reported %d warning or error line(s); inspect collectorLogs before applying.", len(collectorLogs)))
	}

	return jsonStructuredResult(map[string]any{
		"version":        currentVersion,
		"pipelineSource": pipelineSource,
		"sampleSource":   sampleSource,
		"sampleCount":    len(sampleLogs),
		"droppedCount":   dropped,
		"collectorLogs":  collectorLogs,
		"diffs":          diffs,
		"beforeLogs":     sampleLogs,
		"afterLogs":      afterLogs,
		"notes":          nonNilStrings(notes),
	})
}

func (h *Handler) handleApplyLogPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, errResult := requireArgsMap(req.Params.Arguments)
	if errResult != nil {
		return errResult, nil
	}

	action, errResult := optionalStringArg(args, "action")
	if errResult != nil {
		return errResult, nil
	}
	if action == "" {
		action = "upsert"
	}

	dryRun := true
	if parsed, present, err := parseBoolArg(args, "dryRun"); err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	} else if present {
		dryRun = parsed
	}

	expectedVersion, hasExpectedVersion, err := parseOptionalIntArg(args, "expectedVersion")
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}
	sampleLimit, _, err := parseOptionalIntArg(args, "limit")
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}
	if sampleLimit < 0 || sampleLimit > maxPipelinePreviewLimit {
		return validationErrorf("limit", "must be between 0 and %d", maxPipelinePreviewLimit), nil
	}

	client, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}

	current, errResult := h.fetchLogPipelineState(ctx, client, "latest")
	if errResult != nil {
		return errResult, nil
	}
	if hasExpectedVersion && current.Version != expectedVersion {
		return errorWithStructuredContent(
			CodeConflict,
			fmt.Sprintf("Log pipeline version conflict: expected %d, current version is %d. Re-read with signoz_list_log_pipelines and retry.", expectedVersion, current.Version),
			map[string]any{"expectedVersion": expectedVersion, "currentVersion": current.Version},
		), nil
	}

	next, err := computeNextPipelines(action, args, current.Pipelines)
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}
	postable := toPostablePipelines(next)
	diff := diffPipelineLists(current.Pipelines, postable)

	notes := []string{}
	if action == "replace_all" && len(postable) == 0 {
		notes = append(notes, "Warning: this request removes all log pipelines.")
	}

	var sampleLogs []map[string]any
	if sampleLimit > 0 {
		previewArgs := map[string]any{"limit": sampleLimit}
		for _, k := range []string{"filter", "service", "timeRange"} {
			if v, ok := args[k]; ok {
				previewArgs[k] = v
			}
		}
		fetched, fetchNotes, errResult := h.fetchSampleLogsForPipeline(ctx, client, previewArgs, sampleLimit)
		if errResult != nil {
			return errResult, nil
		}
		sampleLogs = fetched
		notes = append(notes, fetchNotes...)
	}

	simLogs := sampleLogs
	if len(simLogs) == 0 {
		simLogs = []map[string]any{{"body": ""}}
	}
	afterLogs, collectorLogs, errResult := h.runPipelinePreview(ctx, client, postable, simLogs)
	if errResult != nil {
		return errResult, nil
	}

	var preview map[string]any
	if len(sampleLogs) > 0 {
		diffs, dropped := diffLogRecords(sampleLogs, afterLogs)
		preview = map[string]any{
			"sampleCount":  len(sampleLogs),
			"droppedCount": dropped,
			"diffs":        diffs,
			"afterLogs":    afterLogs,
		}
	}

	if len(collectorLogs) > 0 {
		notes = append(notes, fmt.Sprintf("Collector simulator reported %d warning or error line(s); inspect collectorLogs.", len(collectorLogs)))
	}

	if dryRun {
		notes = append(notes, "dryRun=true: validated and simulated without publishing. Re-run with dryRun=false to apply.")
		return jsonStructuredResult(map[string]any{
			"dryRun":          true,
			"action":          action,
			"previousVersion": current.Version,
			"diff":            diff,
			"pipelines":       postable,
			"collectorLogs":   collectorLogs,
			"preview":         preview,
			"notes":           notes,
		})
	}

	if pipelineDiffEmpty(diff) {
		notes = append(notes, "No changes detected compared to the latest version; skipped publishing a duplicate version.")
		return jsonStructuredResult(map[string]any{
			"dryRun":          false,
			"applied":         false,
			"action":          action,
			"previousVersion": current.Version,
			"version":         current.Version,
			"diff":            diff,
			"collectorLogs":   collectorLogs,
			"preview":         preview,
			"notes":           notes,
		})
	}

	payload, err := json.Marshal(map[string]any{"pipelines": postable})
	if err != nil {
		return InternalErrorResult("failed to marshal pipeline payload: " + err.Error()), nil
	}
	h.logger.DebugContext(ctx, "Tool called: signoz_apply_log_pipeline",
		slog.String("action", action),
		slog.Int("previousVersion", current.Version),
		slog.Int("pipelines", len(postable)))

	respBody, err := client.ApplyLogPipelines(ctx, payload)
	if err != nil {
		h.logUpstreamFailure(ctx, "Failed to apply log pipelines", err)
		return upstreamError(err), nil
	}
	applied, ok := parseLogPipelineResponse(respBody)
	if !ok {
		h.logger.WarnContext(ctx, "Unexpected response shape from apply log pipelines endpoint; upstream contract may have changed",
			slog.String("response", logpkg.TruncBody(respBody)))
		return upstreamResponseError("SigNoz accepted the apply request but returned an unreadable response shape; check signoz_list_log_pipelines before retrying"), nil
	}

	notes = append(notes, "New version saved. Poll signoz_list_log_pipelines to confirm collectors report deployStatus=deployed, then query fresh logs with signoz_search_logs.")
	return jsonStructuredResult(map[string]any{
		"dryRun":          false,
		"applied":         true,
		"action":          action,
		"previousVersion": current.Version,
		"version":         applied.Version,
		"diff":            diff,
		"pipelines":       applied.Pipelines,
		"history":         applied.History,
		"collectorLogs":   collectorLogs,
		"preview":         preview,
		"notes":           notes,
	})
}

func (h *Handler) handleRollbackLogPipeline(ctx context.Context, req mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, errResult := requireArgsMap(req.Params.Arguments)
	if errResult != nil {
		return errResult, nil
	}

	versionRaw, present, err := parsePipelineVersionArg(args, "version")
	if err != nil || !present || versionRaw == "" {
		if err != nil {
			return errorWithCode(CodeValidationFailed, err.Error()), nil
		}
		return validationError("version", "cannot be empty"), nil
	}
	targetVersion, err := signozclient.NormalizeLogPipelineVersion(versionRaw)
	if err != nil || targetVersion == "latest" {
		if err != nil {
			return errorWithCode(CodeValidationFailed, err.Error()), nil
		}
		return validationError("version", "must be a saved numeric version from 1 to 127, not 'latest'"), nil
	}

	expectedVersion, hasExpectedVersion, err := parseOptionalIntArg(args, "expectedVersion")
	if err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	}
	dryRun := true
	if parsed, hasDryRun, err := parseBoolArg(args, "dryRun"); err != nil {
		return errorWithCode(CodeValidationFailed, err.Error()), nil
	} else if hasDryRun {
		dryRun = parsed
	}

	client, err := h.GetClient(ctx)
	if err != nil {
		return clientError(err), nil
	}

	current, errResult := h.fetchLogPipelineState(ctx, client, "latest")
	if errResult != nil {
		return errResult, nil
	}
	if hasExpectedVersion && current.Version != expectedVersion {
		return errorWithStructuredContent(
			CodeConflict,
			fmt.Sprintf("Log pipeline version conflict: expected %d, current version is %d. Re-read with signoz_list_log_pipelines and retry.", expectedVersion, current.Version),
			map[string]any{"expectedVersion": expectedVersion, "currentVersion": current.Version},
		), nil
	}

	target, errResult := h.fetchLogPipelineState(ctx, client, targetVersion)
	if errResult != nil {
		return errResult, nil
	}

	postable := toPostablePipelines(target.Pipelines)
	diff := diffPipelineLists(current.Pipelines, postable)
	notes := []string{}
	if pipelineDiffEmpty(diff) {
		notes = append(notes, fmt.Sprintf("Version %s already matches the current pipelines (version %d); nothing to roll back.", targetVersion, current.Version))
		return jsonStructuredResult(map[string]any{
			"dryRun":          dryRun,
			"applied":         false,
			"targetVersion":   target.Version,
			"previousVersion": current.Version,
			"version":         current.Version,
			"diff":            diff,
			"notes":           notes,
		})
	}

	_, collectorLogs, errResult := h.runPipelinePreview(ctx, client, postable, []map[string]any{{"body": ""}})
	if errResult != nil {
		return errResult, nil
	}

	if dryRun {
		notes = append(notes, "dryRun=true: rollback diff computed without publishing. Re-run with dryRun=false to apply.")
		return jsonStructuredResult(map[string]any{
			"dryRun":          true,
			"targetVersion":   target.Version,
			"previousVersion": current.Version,
			"diff":            diff,
			"pipelines":       postable,
			"collectorLogs":   collectorLogs,
			"notes":           notes,
		})
	}

	payload, err := json.Marshal(map[string]any{"pipelines": postable})
	if err != nil {
		return InternalErrorResult("failed to marshal rollback payload: " + err.Error()), nil
	}
	respBody, err := client.ApplyLogPipelines(ctx, payload)
	if err != nil {
		h.logUpstreamFailure(ctx, "Failed to roll back log pipelines", err, slog.String("targetVersion", targetVersion))
		return upstreamError(err), nil
	}
	applied, ok := parseLogPipelineResponse(respBody)
	if !ok {
		h.logger.WarnContext(ctx, "Unexpected response shape from rollback apply request; upstream contract may have changed",
			slog.String("response", logpkg.TruncBody(respBody)))
		return upstreamResponseError("SigNoz accepted the rollback request but returned an unreadable response shape; check signoz_list_log_pipelines before retrying"), nil
	}
	notes = append(notes, "Rollback published as a new version. Poll signoz_list_log_pipelines to confirm collectors report deployStatus=deployed.")
	return jsonStructuredResult(map[string]any{
		"dryRun":          false,
		"applied":         true,
		"targetVersion":   target.Version,
		"previousVersion": current.Version,
		"version":         applied.Version,
		"diff":            diff,
		"pipelines":       applied.Pipelines,
		"history":         applied.History,
		"collectorLogs":   collectorLogs,
		"notes":           notes,
	})
}

func computeNextPipelines(action string, args map[string]any, current []map[string]any) ([]map[string]any, error) {
	switch action {
	case "upsert":
		raw, ok := args["pipeline"].(map[string]any)
		if !ok || raw == nil {
			return nil, fmt.Errorf(`%s "pipeline" object is required for action="upsert"`, validationErrorPrefix)
		}
		candidate := cloneAnyMap(raw)
		orderID, hasOrderID, err := parseOptionalIntArg(args, "orderId")
		if err != nil {
			return nil, fmt.Errorf("%s %w", validationErrorPrefix, err)
		}
		if hasOrderID && orderID <= 0 {
			return nil, fmt.Errorf(`%s "orderId" must be >= 1`, validationErrorPrefix)
		}
		idx, err := findUpsertIndex(current, candidate)
		if err != nil {
			return nil, err
		}
		if idx >= 0 {
			existing := current[idx]
			if candidateID := pipelineString(candidate, "id"); candidateID == "" {
				candidate["id"] = pipelineString(existing, "id")
			}
			for _, field := range []string{"name", "alias", "description", "enabled", "filter", "config"} {
				if val, has := candidate[field]; !has || val == nil {
					if prev, prevHas := existing[field]; prevHas && prev != nil {
						candidate[field] = cloneValue(prev)
					}
				}
			}
			normalizePipelineDefaults(candidate, 1)
			if err := validatePipeline(candidate, 0); err != nil {
				return nil, err
			}
			next := make([]map[string]any, len(current))
			for i, p := range current {
				next[i] = cloneAnyMap(p)
			}
			next = slices.Delete(next, idx, idx+1)
			insertAt := idx
			if hasOrderID {
				insertAt = min(orderID-1, len(next))
			}
			next = slices.Insert(next, insertAt, candidate)
			return renumberPipelines(next), nil
		}
		normalizePipelineDefaults(candidate, 1)
		if err := validatePipeline(candidate, 0); err != nil {
			return nil, err
		}
		next := make([]map[string]any, len(current))
		for i, p := range current {
			next[i] = cloneAnyMap(p)
		}
		insertAt := len(next)
		if hasOrderID {
			insertAt = min(orderID-1, len(next))
		}
		next = slices.Insert(next, insertAt, candidate)
		return renumberPipelines(next), nil

	case "enable", "disable":
		target, errRes := optionalStringArg(args, "pipelineId")
		if errRes != nil {
			return nil, fmt.Errorf(`%s "pipelineId" must be a string`, validationErrorPrefix)
		}
		idx, err := findPipelineIndex(current, target)
		if err != nil {
			return nil, err
		}
		if idx < 0 {
			return nil, fmt.Errorf(`%s no pipeline found matching %q`, validationErrorPrefix, target)
		}
		next := make([]map[string]any, len(current))
		for i, p := range current {
			next[i] = cloneAnyMap(p)
		}
		next[idx]["enabled"] = action == "enable"
		return renumberPipelines(next), nil

	case "delete":
		target, errRes := optionalStringArg(args, "pipelineId")
		if errRes != nil {
			return nil, fmt.Errorf(`%s "pipelineId" must be a string`, validationErrorPrefix)
		}
		idx, err := findPipelineIndex(current, target)
		if err != nil {
			return nil, err
		}
		if idx < 0 {
			return nil, fmt.Errorf(`%s no pipeline found matching %q`, validationErrorPrefix, target)
		}
		next := make([]map[string]any, 0, len(current)-1)
		for i, p := range current {
			if i != idx {
				next = append(next, cloneAnyMap(p))
			}
		}
		return renumberPipelines(next), nil

	case "reorder":
		rawIDs, ok := args["orderIds"].([]any)
		if !ok {
			return nil, fmt.Errorf(`%s "orderIds" array is required for action="reorder"`, validationErrorPrefix)
		}
		if len(rawIDs) != len(current) {
			return nil, fmt.Errorf(`%s "orderIds" must list all %d existing pipelines (got %d)`, validationErrorPrefix, len(current), len(rawIDs))
		}
		used := make(map[int]struct{}, len(current))
		next := make([]map[string]any, 0, len(current))
		for i, raw := range rawIDs {
			target, ok := raw.(string)
			if !ok || strings.TrimSpace(target) == "" {
				return nil, fmt.Errorf(`%s "orderIds"[%d] must be a non-empty string`, validationErrorPrefix, i)
			}
			idx, err := findPipelineIndex(current, target)
			if err != nil {
				return nil, err
			}
			if idx < 0 {
				return nil, fmt.Errorf(`%s "orderIds" entry %q matches no existing pipeline`, validationErrorPrefix, target)
			}
			if _, dup := used[idx]; dup {
				return nil, fmt.Errorf(`%s "orderIds" lists pipeline %q more than once`, validationErrorPrefix, target)
			}
			used[idx] = struct{}{}
			next = append(next, cloneAnyMap(current[idx]))
		}
		return renumberPipelines(next), nil

	case "replace_all":
		items, present, err := parseMapSliceArg(args["pipelines"], "pipelines")
		if err != nil {
			return nil, err
		}
		if !present {
			return nil, fmt.Errorf(`%s "pipelines" array is required for action="replace_all"`, validationErrorPrefix)
		}
		for i, p := range items {
			normalizePipelineDefaults(p, i+1)
			if err := validatePipeline(p, i); err != nil {
				return nil, err
			}
		}
		return renumberPipelines(items), nil

	default:
		return nil, fmt.Errorf(`%s unsupported action %q; use upsert, enable, disable, delete, reorder, or replace_all`, validationErrorPrefix, action)
	}
}

func (h *Handler) fetchLogPipelineState(ctx context.Context, client signozclient.Client, version string) (logPipelineResponse, *mcp.CallToolResult) {
	body, err := client.GetLogPipelines(ctx, version)
	if err != nil {
		h.logUpstreamFailure(ctx, "Failed to fetch log pipelines", err, slog.String("version", version))
		return logPipelineResponse{}, upstreamError(err)
	}
	state, ok := parseLogPipelineResponse(body)
	if !ok {
		h.logger.WarnContext(ctx, "Unexpected response shape from log pipelines endpoint; upstream contract may have changed",
			slog.String("version", version), slog.String("response", logpkg.TruncBody(body)))
		return logPipelineResponse{}, upstreamResponseError("SigNoz returned log pipelines in an unreadable shape; retry, and report it if it persists")
	}
	return state, nil
}

func (h *Handler) fetchSampleLogsForPipeline(ctx context.Context, client signozclient.Client, args map[string]any, defaultLimit int) ([]map[string]any, []string, *mcp.CallToolResult) {
	searchArgs := map[string]any{}
	for _, k := range []string{"filter", "service", "severity", "searchText", "timeRange", "start", "end", "limit"} {
		if v, ok := args[k]; ok {
			searchArgs[k] = v
		}
	}
	if _, hasLimit := searchArgs["limit"]; !hasLimit {
		searchArgs["limit"] = defaultLimit
	}
	reqData, err := parseSearchLogsArgs(searchArgs)
	if err != nil {
		return nil, nil, errorWithCode(CodeValidationFailed, err.Error())
	}
	if reqData.Limit < 1 {
		reqData.Limit = defaultLimit
	}
	notes := []string{windowNote(reqData.StartTime, reqData.EndTime)}
	if reqData.Limit > maxPipelinePreviewLimit {
		reqData.Limit = maxPipelinePreviewLimit
		notes = append(notes, fmt.Sprintf("Sample log limit clamped to %d for pipeline simulation.", maxPipelinePreviewLimit))
	}

	queryPayload, err := querybuilder.LogsSearch(
		reqData.StartTime, reqData.EndTime, reqData.FilterExpression,
		reqData.Limit, 0,
		querybuilder.RawSearchOptions{},
	)
	if err != nil {
		return nil, nil, InternalErrorResult("failed to build sample logs query: " + err.Error())
	}
	queryJSON, err := json.Marshal(queryPayload)
	if err != nil {
		return nil, nil, InternalErrorResult("failed to marshal sample logs query: " + err.Error())
	}
	respBody, err := client.QueryBuilderV5(ctx, queryJSON)
	if err != nil {
		h.logQueryFailure(ctx, "Failed to fetch sample logs for pipeline preview", err)
		return nil, nil, upstreamQueryError(err, "logs")
	}
	logs, ok := extractRawLogRows(respBody)
	if !ok {
		h.logger.WarnContext(ctx, "Unexpected response shape when fetching sample logs for pipeline preview",
			slog.String("response", logpkg.TruncBody(respBody)))
		return nil, nil, upstreamResponseError("SigNoz returned sample logs in an unreadable shape; pass logs directly or retry")
	}
	return logs, notes, nil
}

func (h *Handler) runPipelinePreview(ctx context.Context, client signozclient.Client, pipelines, logs []map[string]any) ([]map[string]any, []string, *mcp.CallToolResult) {
	body, err := json.Marshal(map[string]any{
		"pipelines": pipelines,
		"logs":      logs,
	})
	if err != nil {
		return nil, nil, InternalErrorResult("failed to marshal preview payload: " + err.Error())
	}
	respBody, err := client.PreviewLogPipelines(ctx, body)
	if err != nil {
		h.logUpstreamFailure(ctx, "Failed to preview log pipelines", err)
		return nil, nil, upstreamError(err)
	}
	outLogs, collectorLogs, ok := parsePreviewResponse(respBody)
	if !ok {
		h.logger.WarnContext(ctx, "Unexpected response shape from log pipeline preview endpoint; upstream contract may have changed",
			slog.String("response", logpkg.TruncBody(respBody)))
		return nil, nil, upstreamResponseError("SigNoz returned log pipeline preview in an unreadable shape; retry, and report it if it persists")
	}
	return outLogs, collectorLogs, nil
}

func buildPipelineStatusNotes(state logPipelineResponse) []string {
	notes := []string{}
	if len(state.Pipelines) == 0 {
		notes = append(notes, "No log pipelines are configured in this version.")
	}
	if len(state.History) > 0 {
		latest := state.History[0]
		if status := pipelineString(latest, "deployStatus"); status != "" && status != "deployed" {
			notes = append(notes, fmt.Sprintf("Latest history entry reports deployStatus=%s.", status))
		}
	}
	return notes
}

func jsonStructuredResult(v any) (*mcp.CallToolResult, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return InternalErrorResult("failed to marshal response: " + err.Error()), nil
	}
	return structuredResult(payload), nil
}
