package tools

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPipelinePreviewLimit = 5
	maxPipelinePreviewLimit     = 50
)

var (
	validPipelineSeverityLevels = []string{"trace", "debug", "info", "warn", "error", "fatal"}
	validPipelineJSONMappings   = []string{"host", "service", "environment", "severity", "trace_id", "span_id", "trace_flags", "message"}
	validPipelineEpochLayouts   = []string{"s", "ms", "us", "ns", "s.ms", "s.us", "s.ns"}
)

type logPipelineResponse struct {
	Version   int              `json:"version"`
	Pipelines []map[string]any `json:"pipelines"`
	History   []map[string]any `json:"history"`
}

type logPipelineDiff struct {
	Added     []string `json:"added"`
	Updated   []string `json:"updated"`
	Removed   []string `json:"removed"`
	Reordered bool     `json:"reordered"`
}

type logRecordDiff struct {
	Index   int            `json:"index"`
	ID      string         `json:"id,omitempty"`
	Matched bool           `json:"matched"`
	Changed bool           `json:"changed"`
	Changes map[string]any `json:"changes,omitempty"`
}

func decodeJSONWithNumbers(raw []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(dst)
}

func parseLogPipelineResponse(raw []byte) (logPipelineResponse, bool) {
	var envelope struct {
		Data *struct {
			Version   *int             `json:"version"`
			Pipelines []map[string]any `json:"pipelines"`
			History   []map[string]any `json:"history"`
		} `json:"data"`
	}
	if err := decodeJSONWithNumbers(raw, &envelope); err != nil || envelope.Data == nil {
		return logPipelineResponse{}, false
	}
	out := logPipelineResponse{
		Pipelines: envelope.Data.Pipelines,
		History:   envelope.Data.History,
	}
	if envelope.Data.Version != nil {
		out.Version = *envelope.Data.Version
	}
	if out.Pipelines == nil {
		out.Pipelines = []map[string]any{}
	}
	if out.History == nil {
		out.History = []map[string]any{}
	}
	return out, true
}

func parseOptionalIntArg(args map[string]any, key string) (int, bool, error) {
	val, present, ok := looseInt(args[key])
	if !ok {
		return 0, false, fmt.Errorf(`invalid %q value: must be an integer`, key)
	}
	if !present {
		return 0, false, nil
	}
	return int(val), true, nil
}

func parsePipelineVersionArg(args map[string]any, key string) (string, bool, error) {
	raw, exists := args[key]
	if !exists || raw == nil {
		return "", false, nil
	}
	switch v := raw.(type) {
	case string:
		return strings.TrimSpace(v), true, nil
	case int:
		return strconv.Itoa(v), true, nil
	case int64:
		return strconv.FormatInt(v, 10), true, nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return "", false, fmt.Errorf(`invalid %q value: must be "latest" or an integer`, key)
		}
		return strconv.FormatInt(int64(v), 10), true, nil
	case json.Number:
		if _, err := v.Int64(); err != nil {
			return "", false, fmt.Errorf(`invalid %q value %q: must be "latest" or an integer`, key, v.String())
		}
		return v.String(), true, nil
	default:
		return "", false, fmt.Errorf(`invalid %q value: must be "latest" or an integer`, key)
	}
}

func parseMapSliceArg(raw any, key string) ([]map[string]any, bool, error) {
	if raw == nil {
		return nil, false, nil
	}
	items, ok := raw.([]any)
	if !ok {
		return nil, false, fmt.Errorf(`%s %q must be an array of objects`, validationErrorPrefix, key)
	}
	out := make([]map[string]any, 0, len(items))
	for i, item := range items {
		m, ok := item.(map[string]any)
		if !ok || m == nil {
			return nil, false, fmt.Errorf(`%s %q[%d] must be an object`, validationErrorPrefix, key, i)
		}
		out = append(out, cloneAnyMap(m))
	}
	return out, true, nil
}

func cloneAnyMap(src map[string]any) map[string]any {
	if src == nil {
		return nil
	}
	raw, err := json.Marshal(src)
	if err != nil {
		out := make(map[string]any, len(src))
		maps.Copy(out, src)
		return out
	}
	var out map[string]any
	if err := decodeJSONWithNumbers(raw, &out); err != nil {
		out = make(map[string]any, len(src))
		maps.Copy(out, src)
	}
	return out
}

func cloneValue(src any) any {
	raw, err := json.Marshal(src)
	if err != nil {
		return src
	}
	var out any
	if err := decodeJSONWithNumbers(raw, &out); err != nil {
		return src
	}
	return out
}

func pipelineString(p map[string]any, key string) string {
	s, _ := p[key].(string)
	return s
}

func pipelineLabel(p map[string]any) string {
	if name := pipelineString(p, "name"); name != "" {
		return name
	}
	if alias := pipelineString(p, "alias"); alias != "" {
		return alias
	}
	return pipelineString(p, "id")
}

func pipelineIdentity(p map[string]any) string {
	if alias := pipelineString(p, "alias"); alias != "" {
		return "alias:" + alias
	}
	if name := pipelineString(p, "name"); name != "" {
		return "name:" + name
	}
	return "id:" + pipelineString(p, "id")
}

func findPipelineIndex(pipelines []map[string]any, target string) (int, error) {
	if target == "" {
		return -1, fmt.Errorf(`%s "pipelineId" cannot be empty`, validationErrorPrefix)
	}
	if idx := uniqueMatch(pipelines, "id", target); idx != -2 {
		if idx >= 0 {
			return idx, nil
		}
	} else {
		return -1, fmt.Errorf(`%s multiple pipelines match id %q`, validationErrorPrefix, target)
	}
	if idx := uniqueMatch(pipelines, "alias", target); idx != -2 {
		if idx >= 0 {
			return idx, nil
		}
	} else {
		return -1, fmt.Errorf(`%s multiple pipelines match alias %q`, validationErrorPrefix, target)
	}
	if idx := uniqueMatch(pipelines, "name", target); idx != -2 {
		if idx >= 0 {
			return idx, nil
		}
	} else {
		return -1, fmt.Errorf(`%s multiple pipelines match name %q`, validationErrorPrefix, target)
	}
	return -1, nil
}

func uniqueMatch(pipelines []map[string]any, field, target string) int {
	match := -1
	for i, p := range pipelines {
		if pipelineString(p, field) == target {
			if match != -1 {
				return -2
			}
			match = i
		}
	}
	return match
}

func findUpsertIndex(pipelines []map[string]any, candidate map[string]any) (int, error) {
	if id := pipelineString(candidate, "id"); id != "" {
		if idx := uniqueMatch(pipelines, "id", id); idx >= 0 {
			return idx, nil
		} else if idx == -2 {
			return -1, fmt.Errorf(`%s multiple pipelines match id %q`, validationErrorPrefix, id)
		}
	}
	if alias := pipelineString(candidate, "alias"); alias != "" {
		if idx := uniqueMatch(pipelines, "alias", alias); idx >= 0 {
			return idx, nil
		} else if idx == -2 {
			return -1, fmt.Errorf(`%s multiple pipelines match alias %q`, validationErrorPrefix, alias)
		}
	}
	if name := pipelineString(candidate, "name"); name != "" {
		if idx := uniqueMatch(pipelines, "name", name); idx >= 0 {
			return idx, nil
		} else if idx == -2 {
			return -1, fmt.Errorf(`%s multiple pipelines match name %q`, validationErrorPrefix, name)
		}
	}
	return -1, nil
}

func normalizePipelineDefaults(p map[string]any, orderID int) {
	if orderID > 0 {
		p["orderId"] = orderID
	} else if _, has := p["orderId"]; !has {
		p["orderId"] = 1
	}
	if _, has := p["enabled"]; !has {
		p["enabled"] = true
	}
	if _, has := p["description"]; !has {
		p["description"] = ""
	}
	if f, has := p["filter"]; !has || f == nil {
		p["filter"] = map[string]any{"op": "AND", "items": []any{}}
	}
	if rawCfg, has := p["config"]; has && rawCfg != nil {
		if ops, ok := rawCfg.([]any); ok {
			for i, item := range ops {
				if op, ok := item.(map[string]any); ok {
					if v, ok, _ := parseOptionalIntArg(op, "orderId"); !ok || v <= 0 {
						op["orderId"] = i + 1
					}
				}
			}
		}
	} else {
		p["config"] = []any{}
	}
}

func renumberPipelines(pipelines []map[string]any) []map[string]any {
	out := make([]map[string]any, len(pipelines))
	for i, p := range pipelines {
		cp := cloneAnyMap(p)
		cp["orderId"] = i + 1
		out[i] = cp
	}
	return out
}

func toPostablePipelines(pipelines []map[string]any) []map[string]any {
	out := make([]map[string]any, len(pipelines))
	for i, p := range pipelines {
		cp := cloneAnyMap(p)
		cp["orderId"] = i + 1
		if f, has := cp["filter"]; !has || f == nil {
			cp["filter"] = map[string]any{"op": "AND", "items": []any{}}
		}
		if _, has := cp["config"]; !has || cp["config"] == nil {
			cp["config"] = []any{}
		}
		out[i] = map[string]any{
			"id":          pipelineString(cp, "id"),
			"orderId":     i + 1,
			"name":        pipelineString(cp, "name"),
			"alias":       pipelineString(cp, "alias"),
			"description": pipelineString(cp, "description"),
			"enabled":     boolOrFalse(cp["enabled"]),
			"filter":      cp["filter"],
			"config":      cp["config"],
		}
	}
	return out
}

func boolOrFalse(v any) bool {
	b, _ := v.(bool)
	return b
}

func validatePipeline(p map[string]any, index int) error {
	prefix := fmt.Sprintf("pipeline[%d]", index)
	if name := pipelineString(p, "name"); name != "" {
		prefix = fmt.Sprintf("pipeline %q", name)
	}
	if strings.TrimSpace(pipelineString(p, "name")) == "" {
		return fmt.Errorf(`%s %s requires a non-empty "name"`, validationErrorPrefix, prefix)
	}
	if strings.TrimSpace(pipelineString(p, "alias")) == "" {
		return fmt.Errorf(`%s %s requires a non-empty "alias"`, validationErrorPrefix, prefix)
	}
	if f, ok := p["filter"]; ok && f != nil {
		if _, ok := f.(map[string]any); !ok {
			return fmt.Errorf(`%s %s "filter" must be a FilterSet object ({"op":"AND","items":[...]})`, validationErrorPrefix, prefix)
		}
	}

	rawCfg, hasCfg := p["config"]
	if !hasCfg || rawCfg == nil {
		return nil
	}
	ops, ok := rawCfg.([]any)
	if !ok {
		return fmt.Errorf(`%s %s "config" must be an array of operator objects`, validationErrorPrefix, prefix)
	}

	seenIDs := make(map[string]struct{}, len(ops))
	seenOutputs := make(map[string]struct{}, len(ops))
	for i, item := range ops {
		op, ok := item.(map[string]any)
		if !ok || op == nil {
			return fmt.Errorf(`%s %s config[%d] must be an operator object`, validationErrorPrefix, prefix, i)
		}
		id := strings.TrimSpace(pipelineString(op, "id"))
		opType := strings.TrimSpace(pipelineString(op, "type"))
		output := strings.TrimSpace(pipelineString(op, "output"))
		if id == "" {
			return fmt.Errorf(`%s %s config[%d] requires a non-empty "id"`, validationErrorPrefix, prefix, i)
		}
		if opType == "" {
			return fmt.Errorf(`%s %s operator %q requires a non-empty "type"`, validationErrorPrefix, prefix, id)
		}
		if i < len(ops)-1 && output == "" {
			return fmt.Errorf(`%s %s operator %q must set "output" to chain to the next operator`, validationErrorPrefix, prefix, id)
		}
		if i == len(ops)-1 && output != "" {
			return fmt.Errorf(`%s %s last operator %q must have an empty "output"`, validationErrorPrefix, prefix, id)
		}
		if _, dup := seenIDs[id]; dup {
			return fmt.Errorf(`%s %s has duplicate operator id %q`, validationErrorPrefix, prefix, id)
		}
		if output != "" {
			if _, dup := seenOutputs[output]; dup {
				return fmt.Errorf(`%s %s has duplicate operator output %q`, validationErrorPrefix, prefix, output)
			}
			if output == id {
				return fmt.Errorf(`%s %s operator %q cannot have "output" equal to "id"`, validationErrorPrefix, prefix, id)
			}
		}
		if err := validatePipelineOperator(prefix, op, id, opType); err != nil {
			return err
		}
		seenIDs[id] = struct{}{}
		if output != "" {
			seenOutputs[output] = struct{}{}
		}
	}
	return nil
}

func validatePipelineOperator(pipelinePrefix string, op map[string]any, id, opType string) error {
	switch opType {
	case "json_parser":
		if pipelineString(op, "parse_from") == "" && pipelineString(op, "parse_to") == "" {
			return fmt.Errorf(`%s %s json_parser %q requires "parse_from" or "parse_to"`, validationErrorPrefix, pipelinePrefix, id)
		}
		if mapping, ok := op["mapping"].(map[string]any); ok {
			for k := range mapping {
				if !slices.Contains(validPipelineJSONMappings, strings.ToLower(k)) {
					return fmt.Errorf(`%s %s json_parser %q has invalid mapping key %q`, validationErrorPrefix, pipelinePrefix, id, k)
				}
			}
		}
	case "grok_parser":
		if pipelineString(op, "pattern") == "" {
			return fmt.Errorf(`%s %s grok_parser %q requires "pattern"`, validationErrorPrefix, pipelinePrefix, id)
		}
	case "regex_parser":
		expr := pipelineString(op, "regex")
		if expr == "" {
			return fmt.Errorf(`%s %s regex_parser %q requires "regex"`, validationErrorPrefix, pipelinePrefix, id)
		}
		re, err := regexp.Compile(expr)
		if err != nil {
			return fmt.Errorf(`%s %s regex_parser %q has invalid regex: %v`, validationErrorPrefix, pipelinePrefix, id, err)
		}
		hasNamedGroup := false
		for _, name := range re.SubexpNames() {
			if name != "" {
				hasNamedGroup = true
				break
			}
		}
		if !hasNamedGroup {
			return fmt.Errorf(`%s %s regex_parser %q regex must include at least one named capture group (?P<name>...)`, validationErrorPrefix, pipelinePrefix, id)
		}
	case "copy", "move":
		if pipelineString(op, "from") == "" || pipelineString(op, "to") == "" {
			return fmt.Errorf(`%s %s %s %q requires "from" and "to"`, validationErrorPrefix, pipelinePrefix, opType, id)
		}
	case "add":
		if pipelineString(op, "field") == "" || pipelineString(op, "value") == "" {
			return fmt.Errorf(`%s %s add %q requires "field" and "value"`, validationErrorPrefix, pipelinePrefix, id)
		}
	case "remove":
		if pipelineString(op, "field") == "" {
			return fmt.Errorf(`%s %s remove %q requires "field"`, validationErrorPrefix, pipelinePrefix, id)
		}
	case "trace_parser":
		hasField := false
		for _, key := range []string{"trace_id", "span_id", "trace_flags"} {
			if nested, ok := op[key].(map[string]any); ok {
				pf := pipelineString(nested, "parse_from")
				if pf != "" {
					hasField = true
					if !hasValidOtelPrefix(pf) {
						return fmt.Errorf(`%s %s trace_parser %q %s.parse_from must start with body, attributes, or resource`, validationErrorPrefix, pipelinePrefix, id, key)
					}
				}
			}
		}
		if !hasField {
			return fmt.Errorf(`%s %s trace_parser %q requires at least one of trace_id, span_id, or trace_flags with parse_from`, validationErrorPrefix, pipelinePrefix, id)
		}
	case "retain":
		fields, ok := op["fields"].([]any)
		if !ok || len(fields) == 0 {
			return fmt.Errorf(`%s %s retain %q requires a non-empty "fields" array`, validationErrorPrefix, pipelinePrefix, id)
		}
	case "time_parser":
		if pipelineString(op, "parse_from") == "" {
			return fmt.Errorf(`%s %s time_parser %q requires "parse_from"`, validationErrorPrefix, pipelinePrefix, id)
		}
		layoutType := pipelineString(op, "layout_type")
		if layoutType != "epoch" && layoutType != "strptime" {
			return fmt.Errorf(`%s %s time_parser %q "layout_type" must be "epoch" or "strptime"`, validationErrorPrefix, pipelinePrefix, id)
		}
		layout := pipelineString(op, "layout")
		if layout == "" {
			return fmt.Errorf(`%s %s time_parser %q requires "layout"`, validationErrorPrefix, pipelinePrefix, id)
		}
		if layoutType == "epoch" && !slices.Contains(validPipelineEpochLayouts, layout) {
			return fmt.Errorf(`%s %s time_parser %q has invalid epoch layout %q`, validationErrorPrefix, pipelinePrefix, id, layout)
		}
	case "severity_parser":
		if pipelineString(op, "parse_from") == "" {
			return fmt.Errorf(`%s %s severity_parser %q requires "parse_from"`, validationErrorPrefix, pipelinePrefix, id)
		}
		if mapping, ok := op["mapping"].(map[string]any); ok {
			for k := range mapping {
				if !slices.Contains(validPipelineSeverityLevels, strings.ToLower(k)) {
					return fmt.Errorf(`%s %s severity_parser %q has invalid severity level %q`, validationErrorPrefix, pipelinePrefix, id, k)
				}
			}
		}
	default:
		return fmt.Errorf(`%s %s operator %q has unsupported type %q; use json_parser, grok_parser, regex_parser, copy, move, add, remove, trace_parser, retain, time_parser, or severity_parser`, validationErrorPrefix, pipelinePrefix, id, opType)
	}

	for _, fieldKey := range []string{"parse_from", "parse_to", "from", "to", "field"} {
		if val := pipelineString(op, fieldKey); val != "" && !hasValidOtelPrefix(val) {
			return fmt.Errorf(`%s %s operator %q %q must start with body, attributes, or resource`, validationErrorPrefix, pipelinePrefix, id, fieldKey)
		}
	}
	return nil
}

func hasValidOtelPrefix(val string) bool {
	return strings.HasPrefix(val, "body") || strings.HasPrefix(val, "attributes") || strings.HasPrefix(val, "resource")
}

func canonicalPipelineJSON(p map[string]any) string {
	filter := p["filter"]
	if filter == nil {
		filter = map[string]any{"op": "AND", "items": []any{}}
	}
	config := p["config"]
	if config == nil {
		config = []any{}
	}
	comparable := map[string]any{
		"name":        pipelineString(p, "name"),
		"alias":       pipelineString(p, "alias"),
		"description": pipelineString(p, "description"),
		"enabled":     boolOrFalse(p["enabled"]),
		"filter":      filter,
		"config":      config,
	}
	b, _ := json.Marshal(comparable)
	return string(b)
}

func diffPipelineLists(before, after []map[string]any) logPipelineDiff {
	diff := logPipelineDiff{
		Added:   []string{},
		Updated: []string{},
		Removed: []string{},
	}
	beforeByKey := make(map[string]map[string]any, len(before))
	beforeOrder := make([]string, 0, len(before))
	for _, p := range before {
		key := pipelineIdentity(p)
		beforeByKey[key] = p
		beforeOrder = append(beforeOrder, key)
	}
	afterKeys := make(map[string]struct{}, len(after))
	afterCommon := make([]string, 0, len(after))
	for _, p := range after {
		key := pipelineIdentity(p)
		afterKeys[key] = struct{}{}
		prev, exists := beforeByKey[key]
		if !exists {
			diff.Added = append(diff.Added, pipelineLabel(p))
			continue
		}
		afterCommon = append(afterCommon, key)
		if canonicalPipelineJSON(prev) != canonicalPipelineJSON(p) {
			diff.Updated = append(diff.Updated, pipelineLabel(p))
		}
	}
	beforeCommon := make([]string, 0, len(before))
	for _, key := range beforeOrder {
		if _, exists := afterKeys[key]; !exists {
			diff.Removed = append(diff.Removed, pipelineLabel(beforeByKey[key]))
			continue
		}
		beforeCommon = append(beforeCommon, key)
	}
	diff.Reordered = !slices.Equal(beforeCommon, afterCommon)
	return diff
}

func pipelineDiffEmpty(d logPipelineDiff) bool {
	return len(d.Added) == 0 && len(d.Updated) == 0 && len(d.Removed) == 0 && !d.Reordered
}

func extractRawLogRows(raw []byte) ([]map[string]any, bool) {
	var envelope struct {
		Data *struct {
			Data *struct {
				Results []struct {
					Rows []struct {
						Timestamp any            `json:"timestamp"`
						Data      map[string]any `json:"data"`
					} `json:"rows"`
				} `json:"results"`
			} `json:"data"`
		} `json:"data"`
	}
	if err := decodeJSONWithNumbers(raw, &envelope); err != nil || envelope.Data == nil || envelope.Data.Data == nil {
		return nil, false
	}
	if len(envelope.Data.Data.Results) == 0 {
		return []map[string]any{}, true
	}
	rows := envelope.Data.Data.Results[0].Rows
	logs := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		logs = append(logs, queryRowToSignozLog(row.Timestamp, row.Data))
	}
	return logs, true
}

// Query Builder v5 returns attributes_number as float64 maps, while /api/v1/logs/pipelines/preview
// expects SignozLog with separate attributes_int and attributes_float maps and uint64 nanosecond timestamps.
func queryRowToSignozLog(outerTimestamp any, data map[string]any) map[string]any {
	ts := parseTimestampNanos(data["timestamp"])
	if ts == 0 {
		ts = parseTimestampNanos(outerTimestamp)
	}
	attrsString := toStringMap(data["attributes_string"])
	attrsBool := toBoolMap(data["attributes_bool"])
	attrsInt := toIntMap(data["attributes_int"])
	attrsFloat := toFloatMap(data["attributes_float"])
	resourcesString := toStringMap(data["resources_string"])

	if attrsNum, ok := data["attributes_number"].(map[string]any); ok {
		for k, v := range attrsNum {
			if i, ok := asExactInt64(v); ok {
				attrsInt[k] = i
				continue
			}
			if f, ok := asFloat64(v); ok {
				attrsFloat[k] = f
			}
		}
	}

	return map[string]any{
		"timestamp":         ts,
		"id":                pipelineString(data, "id"),
		"trace_id":          pipelineString(data, "trace_id"),
		"span_id":           pipelineString(data, "span_id"),
		"trace_flags":       uint64OrZero(data["trace_flags"]),
		"severity_text":     pipelineString(data, "severity_text"),
		"severity_number":   uint64OrZero(data["severity_number"]),
		"body":              stringifyLogBody(data["body"]),
		"resources_string":  resourcesString,
		"attributes_string": attrsString,
		"attributes_int":    attrsInt,
		"attributes_float":  attrsFloat,
		"attributes_bool":   attrsBool,
	}
}

func normalizeProvidedLog(raw map[string]any) map[string]any {
	if data, ok := raw["data"].(map[string]any); ok && data != nil {
		if _, hasBody := raw["body"]; !hasBody {
			return queryRowToSignozLog(raw["timestamp"], data)
		}
	}
	if _, hasNumber := raw["attributes_number"]; hasNumber {
		return queryRowToSignozLog(raw["timestamp"], raw)
	}
	out := cloneAnyMap(raw)
	out["timestamp"] = parseTimestampNanos(raw["timestamp"])
	out["body"] = stringifyLogBody(raw["body"])
	if _, ok := out["resources_string"]; !ok || out["resources_string"] == nil {
		out["resources_string"] = map[string]string{}
	}
	if _, ok := out["attributes_string"]; !ok || out["attributes_string"] == nil {
		out["attributes_string"] = map[string]string{}
	}
	if _, ok := out["attributes_int"]; !ok || out["attributes_int"] == nil {
		out["attributes_int"] = map[string]int64{}
	}
	if _, ok := out["attributes_float"]; !ok || out["attributes_float"] == nil {
		out["attributes_float"] = map[string]float64{}
	}
	if _, ok := out["attributes_bool"]; !ok || out["attributes_bool"] == nil {
		out["attributes_bool"] = map[string]bool{}
	}
	return out
}

func stringifyLogBody(v any) string {
	switch b := v.(type) {
	case nil:
		return ""
	case string:
		return b
	default:
		encoded, err := json.Marshal(b)
		if err != nil {
			return fmt.Sprint(b)
		}
		return string(encoded)
	}
}

func parseTimestampNanos(v any) uint64 {
	switch t := v.(type) {
	case string:
		s := strings.TrimSpace(t)
		if s == "" {
			return 0
		}
		if parsed, err := time.Parse(time.RFC3339Nano, s); err == nil {
			if parsed.UnixNano() > 0 {
				return uint64(parsed.UnixNano())
			}
			return 0
		}
		if n, err := strconv.ParseUint(s, 10, 64); err == nil {
			return scaleTimestampNanos(n)
		}
		return 0
	case json.Number:
		if n, err := t.Int64(); err == nil && n > 0 {
			return scaleTimestampNanos(uint64(n))
		}
		if f, err := t.Float64(); err == nil && f > 0 {
			return scaleTimestampNanos(uint64(f))
		}
		return 0
	case float64:
		if t > 0 && !math.IsNaN(t) && !math.IsInf(t, 0) {
			return scaleTimestampNanos(uint64(t))
		}
		return 0
	case int64:
		if t > 0 {
			return scaleTimestampNanos(uint64(t))
		}
		return 0
	case uint64:
		return scaleTimestampNanos(t)
	default:
		return 0
	}
}

func scaleTimestampNanos(n uint64) uint64 {
	switch {
	case n == 0:
		return 0
	case n < 1_000_000_000_000:
		return n * 1_000_000_000
	case n < 1_000_000_000_000_000:
		return n * 1_000_000
	case n < 1_000_000_000_000_000_000:
		return n * 1_000
	default:
		return n
	}
}

func asExactInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return 0, false
		}
		if n < math.MinInt64 || n >= 9223372036854775808.0 {
			return 0, false
		}
		return int64(n), true
	default:
		return 0, false
	}
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	case json.Number:
		f, err := n.Float64()
		return f, err == nil && !math.IsNaN(f) && !math.IsInf(f, 0)
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	default:
		return 0, false
	}
}

func uint64OrZero(v any) uint64 {
	if i, ok := asExactInt64(v); ok && i > 0 {
		return uint64(i)
	}
	return 0
}

func toStringMap(v any) map[string]string {
	out := map[string]string{}
	if m, ok := v.(map[string]any); ok {
		for k, val := range m {
			if s, ok := val.(string); ok {
				out[k] = s
			} else if val != nil {
				out[k] = fmt.Sprint(val)
			}
		}
	}
	return out
}

func toBoolMap(v any) map[string]bool {
	out := map[string]bool{}
	if m, ok := v.(map[string]any); ok {
		for k, val := range m {
			if b, ok := val.(bool); ok {
				out[k] = b
			}
		}
	}
	return out
}

func toIntMap(v any) map[string]int64 {
	out := map[string]int64{}
	if m, ok := v.(map[string]any); ok {
		for k, val := range m {
			if i, ok := asExactInt64(val); ok {
				out[k] = i
			}
		}
	}
	return out
}

func toFloatMap(v any) map[string]float64 {
	out := map[string]float64{}
	if m, ok := v.(map[string]any); ok {
		for k, val := range m {
			if f, ok := asFloat64(val); ok {
				out[k] = f
			}
		}
	}
	return out
}

func diffLogRecords(before, after []map[string]any) ([]logRecordDiff, int) {
	dropped := 0
	if len(before) > len(after) {
		dropped = len(before) - len(after)
	}

	afterByID := make(map[string]map[string]any, len(after))
	uniqueBeforeIDs := true
	seenIDs := make(map[string]struct{}, len(before))
	for _, log := range before {
		id := pipelineString(log, "id")
		if id == "" {
			uniqueBeforeIDs = false
			break
		}
		if _, dup := seenIDs[id]; dup {
			uniqueBeforeIDs = false
			break
		}
		seenIDs[id] = struct{}{}
	}
	if uniqueBeforeIDs {
		for _, log := range after {
			if id := pipelineString(log, "id"); id != "" {
				afterByID[id] = log
			}
		}
	}

	diffs := make([]logRecordDiff, 0, len(before))
	for i, b := range before {
		id := pipelineString(b, "id")
		var a map[string]any
		matched := false
		switch {
		case uniqueBeforeIDs && id != "":
			a, matched = afterByID[id]
		case len(before) == len(after):
			a = after[i]
			matched = true
		}
		entry := logRecordDiff{Index: i, ID: id, Matched: matched}
		if matched {
			changes := diffSingleLog(b, a)
			if len(changes) > 0 {
				entry.Changed = true
				entry.Changes = changes
			}
		}
		diffs = append(diffs, entry)
	}
	return diffs, dropped
}

func diffSingleLog(before, after map[string]any) map[string]any {
	changes := map[string]any{}
	for _, scalar := range []string{"body", "severity_text", "severity_number", "trace_id", "span_id", "trace_flags", "timestamp"} {
		bv := canonicalJSONValue(before[scalar])
		av := canonicalJSONValue(after[scalar])
		if bv != av {
			changes[scalar] = map[string]any{"before": before[scalar], "after": after[scalar]}
		}
	}
	for _, mapKey := range []string{"attributes_string", "attributes_int", "attributes_float", "attributes_bool", "resources_string"} {
		bm := genericMap(before[mapKey])
		am := genericMap(after[mapKey])
		added := map[string]any{}
		changed := map[string]any{}
		removed := []string{}
		for k, av := range am {
			bv, exists := bm[k]
			if !exists {
				added[k] = av
			} else if canonicalJSONValue(bv) != canonicalJSONValue(av) {
				changed[k] = map[string]any{"before": bv, "after": av}
			}
		}
		for k := range bm {
			if _, exists := am[k]; !exists {
				removed = append(removed, k)
			}
		}
		slices.Sort(removed)
		if len(added) > 0 || len(changed) > 0 || len(removed) > 0 {
			section := map[string]any{}
			if len(added) > 0 {
				section["added"] = added
			}
			if len(changed) > 0 {
				section["changed"] = changed
			}
			if len(removed) > 0 {
				section["removed"] = removed
			}
			changes[mapKey] = section
		}
	}
	return changes
}

func genericMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return map[string]any{}
	}
	var out map[string]any
	if err := decodeJSONWithNumbers(raw, &out); err != nil || out == nil {
		return map[string]any{}
	}
	return out
}

func canonicalJSONValue(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func parsePreviewResponse(raw []byte) (logs []map[string]any, collectorLogs []string, ok bool) {
	var envelope struct {
		Data *struct {
			Logs          []map[string]any `json:"logs"`
			CollectorLogs []string         `json:"collectorLogs"`
		} `json:"data"`
	}
	if err := decodeJSONWithNumbers(raw, &envelope); err != nil || envelope.Data == nil {
		return nil, nil, false
	}
	logs = envelope.Data.Logs
	collectorLogs = envelope.Data.CollectorLogs
	if logs == nil {
		logs = []map[string]any{}
	}
	if collectorLogs == nil {
		collectorLogs = []string{}
	}
	return logs, collectorLogs, true
}
