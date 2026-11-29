package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

const (
	ToolSearch      = "memory_search"
	ToolGrep        = "memory_grep"
	ToolGetPage     = "memory_get_page"
	ToolList        = "memory_list"
	ToolWritePage   = "memory_write_page"
	ToolEditPage    = "memory_edit_page"
	ToolAppendDaily = "memory_append_daily"
)

type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
	ReadOnly    bool            `json:"read_only"`
}

// ActorContext captures the caller's pre-authorized read/write scopes for one turn.
type ActorContext struct {
	OrgID        string
	UserID       string
	ReadOnly     bool
	DefaultScope schema.Scope
	ReadScopes   []schema.Scope
	WriteScopes  []schema.Scope
	Timezone     *time.Location
}

// SearchSynthesizer optionally wraps raw RRF retrieval with a lightweight LLM
// sub-agent (metered separately as Memory Search) that synthesizes a cited answer.
type SearchSynthesizer interface {
	Synthesize(ctx context.Context, actor ActorContext, query string, raw schema.SearchResponse) (string, error)
}

type Dispatcher struct {
	Store       *pgstore.Store
	Synthesizer SearchSynthesizer
}

func ToolSpecs(readOnly bool) []ToolSpec {
	readSpecs := []ToolSpec{
		{
			Name:        ToolSearch,
			Description: "Search Jaz memory across authorized scopes using hybrid lexical, alias, temporal, and bi-temporal graph RRF retrieval. Returns cited evidence (or synthesized answer) with evidence_strength and abstention flag.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"query":{"type":"string"},"scopes":{"type":"array","items":{"type":"string"}},"after":{"type":"string","description":"RFC3339 or YYYY-MM-DD lower bound"},"before":{"type":"string","description":"RFC3339 or YYYY-MM-DD upper bound"},"point_in_time":{"type":"string","description":"RFC3339 or YYYY-MM-DD historical snapshot time for bi-temporal edges"},"limit":{"type":"integer","minimum":1,"maximum":50},"deep":{"type":"boolean"},"include_noise":{"type":"boolean"},"raw":{"type":"boolean","description":"Return raw ranked hits without sub-agent synthesis"}},"required":["query"],"additionalProperties":false}`),
			ReadOnly:    true,
		},
		{
			Name:        ToolGrep,
			Description: "Fast 0-pod literal or regex search across memory pages (cloud equivalent of ripgrep) with optional path prefix filter. Returns matching slugs and line numbers.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"pattern":{"type":"string"},"prefix":{"type":"string","description":"Optional slug prefix such as sources/email/2026/11 or projects/"},"scopes":{"type":"array","items":{"type":"string"}},"limit":{"type":"integer","minimum":1,"maximum":100},"include_noise":{"type":"boolean"}},"required":["pattern"],"additionalProperties":false}`),
			ReadOnly:    true,
		},
		{
			Name:        ToolGetPage,
			Description: "Read one memory Markdown page by slug (e.g. people/alice, projects/jaz, SHORT_TERM) with its SHA-256 version, active/historical links, backlinks, and near-miss suggestions.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"scope":{"type":"string","description":"Optional scope selector: user, bot, space, or org"},"include_historical_links":{"type":"boolean"}},"required":["path"],"additionalProperties":false}`),
			ReadOnly:    true,
		},
		{
			Name:        ToolList,
			Description: "List memory pages by path prefix, lane, or task status (open, not-started, in-progress, done, all).",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"prefix":{"type":"string"},"scope":{"type":"string"},"lane":{"type":"string"},"task_status":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":200},"offset":{"type":"integer","minimum":0}},"additionalProperties":false}`),
			ReadOnly:    true,
		},
	}
	if readOnly {
		return readSpecs
	}
	writeSpecs := []ToolSpec{
		{
			Name:        ToolWritePage,
			Description: "Create or replace a Markdown memory page with optimistic SHA-256 expected_version check and synchronous indexing. LONG_TERM is read-only for normal turns; SHORT_TERM enforces a 5,000-char target ceiling.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"scope":{"type":"string"},"content":{"type":"string"},"expected_version":{"type":"string"},"summary":{"type":"string"}},"required":["path","content"],"additionalProperties":false}`),
			ReadOnly:    false,
		},
		{
			Name:        ToolEditPage,
			Description: "Surgically replace one exact unique text block in an existing memory page with optimistic expected_version check.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"scope":{"type":"string"},"old_text":{"type":"string"},"new_text":{"type":"string"},"expected_version":{"type":"string"},"summary":{"type":"string"}},"required":["path","old_text","new_text"],"additionalProperties":false}`),
			ReadOnly:    false,
		},
		{
			Name:        ToolAppendDaily,
			Description: "Atomically append a bullet to today's daily/YYYY-MM-DD page under Notes or Open Loops without clobbering concurrent writes.",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"section":{"type":"string","enum":["Notes","Open Loops"]},"bullet":{"type":"string"},"scope":{"type":"string"},"date":{"type":"string","description":"Optional YYYY-MM-DD override"}},"required":["bullet"],"additionalProperties":false}`),
			ReadOnly:    false,
		},
	}
	return append(readSpecs, writeSpecs...)
}

func IsMemoryTool(name string) bool {
	switch name {
	case ToolSearch, ToolGrep, ToolGetPage, ToolList, ToolWritePage, ToolEditPage, ToolAppendDaily:
		return true
	default:
		return false
	}
}

func IsReadOnlyTool(name string) bool {
	switch name {
	case ToolSearch, ToolGrep, ToolGetPage, ToolList:
		return true
	default:
		return false
	}
}

func (d *Dispatcher) Call(ctx context.Context, actor ActorContext, toolName string, rawArgs json.RawMessage) (any, error) {
	if d.Store == nil {
		return nil, errors.New("memory store not configured")
	}
	if actor.ReadOnly && !IsReadOnlyTool(toolName) {
		return nil, schema.ErrForbidden
	}
	switch toolName {
	case ToolSearch:
		return d.handleSearch(ctx, actor, rawArgs)
	case ToolGrep:
		return d.handleGrep(ctx, actor, rawArgs)
	case ToolGetPage:
		return d.handleGetPage(ctx, actor, rawArgs)
	case ToolList:
		return d.handleList(ctx, actor, rawArgs)
	case ToolWritePage:
		return d.handleWritePage(ctx, actor, rawArgs)
	case ToolEditPage:
		return d.handleEditPage(ctx, actor, rawArgs)
	case ToolAppendDaily:
		return d.handleAppendDaily(ctx, actor, rawArgs)
	default:
		return nil, fmt.Errorf("unknown memory tool %q", toolName)
	}
}

func (d *Dispatcher) handleSearch(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Query        string   `json:"query"`
		Scopes       []string `json:"scopes"`
		After        string   `json:"after"`
		Before       string   `json:"before"`
		PointInTime  string   `json:"point_in_time"`
		Limit        int      `json:"limit"`
		Deep         bool     `json:"deep"`
		IncludeNoise bool     `json:"include_noise"`
		Raw          bool     `json:"raw"`
	}
	if err := json.Unmarshal(rawArgs, &in); err != nil {
		return nil, fmt.Errorf("invalid memory_search arguments: %w", err)
	}
	scopes, err := filterScopes(actor.ReadScopes, in.Scopes)
	if err != nil {
		return nil, err
	}
	after, err := parseOptionalTime("after", in.After)
	if err != nil {
		return nil, err
	}
	before, err := parseOptionalTime("before", in.Before)
	if err != nil {
		return nil, err
	}
	pit, err := parseOptionalTime("point_in_time", in.PointInTime)
	if err != nil {
		return nil, err
	}
	resp, err := d.Store.Search(ctx, schema.SearchOptions{
		Scopes:       scopes,
		Query:        in.Query,
		After:        after,
		Before:       before,
		PointInTime:  pit,
		Limit:        in.Limit,
		Deep:         in.Deep,
		IncludeNoise: in.IncludeNoise,
	})
	if err != nil {
		return nil, err
	}
	if !in.Raw && d.Synthesizer != nil && !resp.Abstain && len(resp.Hits) > 0 {
		answer, synthErr := d.Synthesizer.Synthesize(ctx, actor, in.Query, resp)
		if synthErr == nil && strings.TrimSpace(answer) != "" {
			return map[string]any{
				"answer":            strings.TrimSpace(answer),
				"evidence_strength": resp.EvidenceStrength,
				"abstain":           resp.Abstain,
				"hits":              resp.Hits,
				"graph_hits":        resp.GraphHits,
				"duration_ms":       resp.DurationMs,
			}, nil
		}
	}
	return resp, nil
}

func (d *Dispatcher) handleGrep(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Pattern      string   `json:"pattern"`
		Prefix       string   `json:"prefix"`
		Scopes       []string `json:"scopes"`
		Limit        int      `json:"limit"`
		IncludeNoise bool     `json:"include_noise"`
	}
	if err := json.Unmarshal(rawArgs, &in); err != nil {
		return nil, fmt.Errorf("invalid memory_grep arguments: %w", err)
	}
	scopes, err := filterScopes(actor.ReadScopes, in.Scopes)
	if err != nil {
		return nil, err
	}
	matches, err := d.Store.Grep(ctx, schema.GrepOptions{
		Scopes:       scopes,
		Pattern:      in.Pattern,
		Prefix:       in.Prefix,
		Limit:        in.Limit,
		IncludeNoise: in.IncludeNoise,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"pattern": in.Pattern,
		"matches": matches,
		"count":   len(matches),
	}, nil
}

func (d *Dispatcher) handleGetPage(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Path                   string `json:"path"`
		Scope                  string `json:"scope"`
		IncludeHistoricalLinks bool   `json:"include_historical_links"`
	}
	if err := json.Unmarshal(rawArgs, &in); err != nil {
		return nil, fmt.Errorf("invalid memory_get_page arguments: %w", err)
	}
	// If an explicit scope was specified, resolve strictly within authorized ReadScopes.
	if strings.TrimSpace(in.Scope) != "" {
		sc, err := resolveSingleScope(actor.ReadScopes, actor.DefaultScope, in.Scope)
		if err != nil {
			return nil, err
		}
		return d.getPageFormatted(ctx, sc, in.Path, in.IncludeHistoricalLinks)
	}
	// Otherwise try default scope first, then remaining authorized scopes.
	ordered := prioritizeDefaultScope(actor.ReadScopes, actor.DefaultScope)
	var lastNF *schema.NotFoundError
	for _, sc := range ordered {
		page, err := d.Store.GetPage(ctx, sc, in.Path, in.IncludeHistoricalLinks)
		if err == nil {
			return page, nil
		}
		var nf *schema.NotFoundError
		if errors.As(err, &nf) {
			if lastNF == nil || len(nf.Suggestions) > len(lastNF.Suggestions) {
				lastNF = nf
			}
			continue
		}
		return nil, err
	}
	if lastNF != nil {
		return map[string]any{
			"found":       false,
			"slug":        lastNF.Slug,
			"suggestions": lastNF.Suggestions,
		}, nil
	}
	return nil, schema.ErrNotFound
}

func (d *Dispatcher) getPageFormatted(ctx context.Context, sc schema.Scope, path string, includeHistorical bool) (any, error) {
	page, err := d.Store.GetPage(ctx, sc, path, includeHistorical)
	if err != nil {
		var nf *schema.NotFoundError
		if errors.As(err, &nf) {
			return map[string]any{
				"found":       false,
				"scope":       sc,
				"slug":        nf.Slug,
				"suggestions": nf.Suggestions,
			}, nil
		}
		return nil, err
	}
	return page, nil
}

func (d *Dispatcher) handleList(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Prefix     string `json:"prefix"`
		Scope      string `json:"scope"`
		Lane       string `json:"lane"`
		TaskStatus string `json:"task_status"`
		Limit      int    `json:"limit"`
		Offset     int    `json:"offset"`
	}
	if len(strings.TrimSpace(string(rawArgs))) > 0 && strings.TrimSpace(string(rawArgs)) != "null" {
		if err := json.Unmarshal(rawArgs, &in); err != nil {
			return nil, fmt.Errorf("invalid memory_list arguments: %w", err)
		}
	}
	var scopeFilter []string
	if strings.TrimSpace(in.Scope) != "" {
		scopeFilter = []string{in.Scope}
	}
	scopes, err := filterScopes(actor.ReadScopes, scopeFilter)
	if err != nil {
		return nil, err
	}
	pages, err := d.Store.ListPages(ctx, schema.ListOptions{
		Scopes:     scopes,
		Prefix:     in.Prefix,
		Lane:       in.Lane,
		TaskStatus: in.TaskStatus,
		Limit:      in.Limit,
		Offset:     in.Offset,
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"pages": pages, "count": len(pages)}, nil
}

func (d *Dispatcher) handleWritePage(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Path            string `json:"path"`
		Scope           string `json:"scope"`
		Content         string `json:"content"`
		ExpectedVersion string `json:"expected_version"`
		Summary         string `json:"summary"`
	}
	if err := json.Unmarshal(rawArgs, &in); err != nil {
		return nil, fmt.Errorf("invalid memory_write_page arguments: %w", err)
	}
	sc, err := resolveSingleScope(actor.WriteScopes, actor.DefaultScope, in.Scope)
	if err != nil {
		return nil, err
	}
	page, err := d.Store.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            in.Path,
		Content:         in.Content,
		ExpectedVersion: in.ExpectedVersion,
		ChangeSource:    "agent",
		ActorUserID:     actor.UserID,
		Summary:         in.Summary,
		AllowLongTerm:   false,
	})
	if err != nil {
		var cf *schema.ConflictError
		if errors.As(err, &cf) {
			return map[string]any{
				"conflict": true,
				"error":    err.Error(),
				"current":  cf.Current,
			}, nil
		}
		return nil, err
	}
	return page, nil
}

func (d *Dispatcher) handleEditPage(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Path            string `json:"path"`
		Scope           string `json:"scope"`
		OldText         string `json:"old_text"`
		NewText         string `json:"new_text"`
		ExpectedVersion string `json:"expected_version"`
		Summary         string `json:"summary"`
	}
	if err := json.Unmarshal(rawArgs, &in); err != nil {
		return nil, fmt.Errorf("invalid memory_edit_page arguments: %w", err)
	}
	sc, err := resolveSingleScope(actor.WriteScopes, actor.DefaultScope, in.Scope)
	if err != nil {
		return nil, err
	}
	page, err := d.Store.EditPage(ctx, schema.EditRequest{
		Scope:           sc,
		Slug:            in.Path,
		OldText:         in.OldText,
		NewText:         in.NewText,
		ExpectedVersion: in.ExpectedVersion,
		ChangeSource:    "agent",
		ActorUserID:     actor.UserID,
		Summary:         in.Summary,
		AllowLongTerm:   false,
	})
	if err != nil {
		var cf *schema.ConflictError
		if errors.As(err, &cf) {
			return map[string]any{
				"conflict": true,
				"error":    err.Error(),
				"current":  cf.Current,
			}, nil
		}
		return nil, err
	}
	return page, nil
}

func (d *Dispatcher) handleAppendDaily(ctx context.Context, actor ActorContext, rawArgs json.RawMessage) (any, error) {
	var in struct {
		Section string `json:"section"`
		Bullet  string `json:"bullet"`
		Scope   string `json:"scope"`
		Date    string `json:"date"`
	}
	if err := json.Unmarshal(rawArgs, &in); err != nil {
		return nil, fmt.Errorf("invalid memory_append_daily arguments: %w", err)
	}
	sc, err := resolveSingleScope(actor.WriteScopes, actor.DefaultScope, in.Scope)
	if err != nil {
		return nil, err
	}
	day := time.Now().UTC()
	if actor.Timezone != nil {
		day = time.Now().In(actor.Timezone)
	}
	if parsed, err := parseOptionalTime("date", in.Date); err != nil {
		return nil, err
	} else if parsed != nil {
		day = *parsed
	}
	return d.Store.AppendDaily(ctx, schema.AppendDailyRequest{
		Scope:        sc,
		Date:         day,
		Section:      in.Section,
		Bullet:       in.Bullet,
		ChangeSource: "agent",
		ActorUserID:  actor.UserID,
	})
}

func filterScopes(allowed []schema.Scope, requested []string) ([]schema.Scope, error) {
	if len(allowed) == 0 {
		return nil, schema.ErrForbidden
	}
	if len(requested) == 0 {
		return allowed, nil
	}
	var out []schema.Scope
	for _, req := range requested {
		sc, err := matchScopeSelector(allowed, req)
		if err != nil {
			return nil, err
		}
		out = append(out, sc)
	}
	return out, nil
}

func resolveSingleScope(allowed []schema.Scope, def schema.Scope, selector string) (schema.Scope, error) {
	if len(allowed) == 0 {
		return schema.Scope{}, schema.ErrForbidden
	}
	selector = strings.TrimSpace(selector)
	if selector == "" {
		for _, sc := range allowed {
			if sc == def {
				return sc, nil
			}
		}
		return allowed[0], nil
	}
	return matchScopeSelector(allowed, selector)
}

func matchScopeSelector(allowed []schema.Scope, selector string) (schema.Scope, error) {
	sel := strings.ToLower(strings.TrimSpace(selector))
	for _, sc := range allowed {
		if strings.ToLower(sc.Label()) == sel || strings.ToLower(string(sc.ScopeType)) == sel {
			return sc, nil
		}
	}
	return schema.Scope{}, fmt.Errorf("%w: scope %q is not authorized in this context", schema.ErrForbidden, selector)
}

func prioritizeDefaultScope(scopes []schema.Scope, def schema.Scope) []schema.Scope {
	out := make([]schema.Scope, 0, len(scopes))
	for _, sc := range scopes {
		if sc == def {
			out = append(out, sc)
		}
	}
	for _, sc := range scopes {
		if sc != def {
			out = append(out, sc)
		}
	}
	return out
}

func parseOptionalTime(field, raw string) (*time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02"} {
		if parsed, err := time.Parse(layout, s); err == nil {
			u := parsed.UTC()
			return &u, nil
		}
	}
	return nil, fmt.Errorf("invalid %s date %q: expected RFC3339 or YYYY-MM-DD", field, raw)
}
