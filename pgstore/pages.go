package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/cambridgeadvancedsystems/jaz-memory/markdown"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"github.com/jackc/pgx/v5"
)

func (s *Store) WritePage(ctx context.Context, req schema.WriteRequest) (schema.Page, error) {
	if !schema.ValidScope(req.Scope) {
		return schema.Page{}, schema.ErrInvalidScope
	}
	slug, err := schema.CleanSlug(req.Slug)
	if err != nil {
		return schema.Page{}, err
	}
	warnings, err := schema.ValidateHorizonWrite(slug, req.Content, req.AllowLongTerm)
	if err != nil {
		return schema.Page{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return schema.Page{}, err
	}
	defer tx.Rollback(ctx)

	page, err := s.writePageTx(ctx, tx, slug, req)
	if err != nil {
		return schema.Page{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return schema.Page{}, err
	}
	page.Warnings = warnings
	return page, nil
}

func (s *Store) EditPage(ctx context.Context, req schema.EditRequest) (schema.Page, error) {
	if !schema.ValidScope(req.Scope) {
		return schema.Page{}, schema.ErrInvalidScope
	}
	slug, err := schema.CleanSlug(req.Slug)
	if err != nil {
		return schema.Page{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return schema.Page{}, err
	}
	defer tx.Rollback(ctx)

	if err := lockPageSlugTx(ctx, tx, req.Scope, slug); err != nil {
		return schema.Page{}, err
	}
	cur, found, err := loadPageForUpdate(ctx, tx, req.Scope, slug)
	if err != nil {
		return schema.Page{}, err
	}
	if !found {
		return schema.Page{}, &schema.NotFoundError{Slug: slug}
	}
	if req.ExpectedVersion != "" && cur.Version != req.ExpectedVersion {
		return schema.Page{}, &schema.ConflictError{Current: cur}
	}
	updated, err := markdown.ApplySurgicalEdit(cur.BodyMD, req.OldText, req.NewText)
	if err != nil {
		return schema.Page{}, err
	}
	warnings, err := schema.ValidateHorizonWrite(slug, updated, req.AllowLongTerm)
	if err != nil {
		return schema.Page{}, err
	}
	page, err := s.writePageTx(ctx, tx, slug, schema.WriteRequest{
		Scope:           req.Scope,
		Slug:            slug,
		Content:         updated,
		ExpectedVersion: cur.Version,
		ChangeSource:    nonEmpty(req.ChangeSource, "agent"),
		DreamRunID:      req.DreamRunID,
		ActorUserID:     req.ActorUserID,
		Summary:         req.Summary,
		AllowLongTerm:   req.AllowLongTerm,
	})
	if err != nil {
		return schema.Page{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return schema.Page{}, err
	}
	page.Warnings = warnings
	return page, nil
}

func (s *Store) AppendDaily(ctx context.Context, req schema.AppendDailyRequest) (schema.Page, error) {
	if !schema.ValidScope(req.Scope) {
		return schema.Page{}, schema.ErrInvalidScope
	}
	day := req.Date
	if day.IsZero() {
		day = time.Now().UTC()
	}
	slug := "daily/" + day.Format("2006-01-02")

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return schema.Page{}, err
	}
	defer tx.Rollback(ctx)

	if err := lockPageSlugTx(ctx, tx, req.Scope, slug); err != nil {
		return schema.Page{}, err
	}
	cur, found, err := loadPageForUpdate(ctx, tx, req.Scope, slug)
	if err != nil {
		return schema.Page{}, err
	}
	base := cur.BodyMD
	expected := cur.Version
	if !found {
		base = markdown.RenderDailySkeleton(day)
		expected = ""
	}
	nextContent := markdown.AppendToSection(base, req.Section, req.Bullet)
	occurred := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	page, err := s.writePageTx(ctx, tx, slug, schema.WriteRequest{
		Scope:            req.Scope,
		Slug:             slug,
		Content:          nextContent,
		ExpectedVersion:  expected,
		ChangeSource:     nonEmpty(req.ChangeSource, "agent"),
		ActorUserID:      req.ActorUserID,
		Summary:          "append daily " + nonEmpty(req.Section, "Notes"),
		SourceOccurredAt: &occurred,
		EnqueueIngest:    true,
		Provider:         "daily",
	})
	if err != nil {
		return schema.Page{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return schema.Page{}, err
	}
	return page, nil
}

func (s *Store) writePageTx(ctx context.Context, tx pgx.Tx, slug string, req schema.WriteRequest) (schema.Page, error) {
	if err := lockPageSlugTx(ctx, tx, req.Scope, slug); err != nil {
		return schema.Page{}, err
	}
	existing, found, err := loadPageForUpdate(ctx, tx, req.Scope, slug)
	if err != nil {
		return schema.Page{}, err
	}
	if found {
		if req.ForceCreate {
			return schema.Page{}, &schema.ConflictError{Current: existing}
		}
		if req.ExpectedVersion != "" && existing.Version != req.ExpectedVersion {
			return schema.Page{}, &schema.ConflictError{Current: existing}
		}
	} else if req.ExpectedVersion != "" {
		return schema.Page{}, &schema.ConflictError{}
	}

	parsed := markdown.Parse(slug, req.Content)
	newVersion := schema.DigestVersion(parsed.Raw)
	bodyChars := utf8.RuneCountInString(parsed.Raw)
	occurred := req.SourceOccurredAt
	if occurred == nil {
		occurred = parsed.SourceOccurredAt
	}
	superseded := strings.TrimSpace(req.SupersededBy)
	if superseded == "" {
		superseded = parsed.SupersededBy
	}
	aliasesJSON, err := json.Marshal(parsed.Aliases)
	if err != nil {
		return schema.Page{}, err
	}
	fmJSON, err := json.Marshal(parsed.Frontmatter)
	if err != nil {
		return schema.Page{}, err
	}

	noise := markdown.ClassifyNoise(slug, parsed.Title, parsed.Body)
	if req.IsNoise != nil {
		noise.IsNoise = *req.IsNoise
	}

	changeSource := nonEmpty(req.ChangeSource, "agent")
	updatedBy := nonEmpty(req.ActorUserID, changeSource)

	row := tx.QueryRow(ctx, `
		INSERT INTO memory_pages (
			org_id, scope_type, scope_id, slug, lane, title,
			aliases_jsonb, frontmatter_jsonb, body_md, body_chars,
			version_sha, extractor_version, source_occurred_at, superseded_by,
			deleted_at, updated_by, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10,
			$11, $12, $13, $14,
			NULL, $15, now(), now()
		)
		ON CONFLICT (org_id, scope_type, scope_id, slug) DO UPDATE SET
			lane = EXCLUDED.lane,
			title = EXCLUDED.title,
			aliases_jsonb = EXCLUDED.aliases_jsonb,
			frontmatter_jsonb = EXCLUDED.frontmatter_jsonb,
			body_md = EXCLUDED.body_md,
			body_chars = EXCLUDED.body_chars,
			version_sha = EXCLUDED.version_sha,
			extractor_version = EXCLUDED.extractor_version,
			source_occurred_at = COALESCE(EXCLUDED.source_occurred_at, memory_pages.source_occurred_at),
			superseded_by = EXCLUDED.superseded_by,
			deleted_at = NULL,
			updated_by = EXCLUDED.updated_by,
			updated_at = now()
		RETURNING id, slug, lane, title, aliases_jsonb, frontmatter_jsonb,
			body_md, body_chars, version_sha, source_occurred_at, superseded_by,
			updated_by, created_at, updated_at
	`,
		req.Scope.OrgID, string(req.Scope.ScopeType), req.Scope.ScopeID,
		slug, parsed.Lane, parsed.Title,
		aliasesJSON, fmJSON, parsed.Raw, bodyChars,
		newVersion, schema.ExtractorVersion, occurred, superseded,
		updatedBy,
	)
	page, err := scanPageRow(row, req.Scope)
	if err != nil {
		return schema.Page{}, err
	}

	parentVersion := ""
	if found {
		parentVersion = existing.Version
	}
	if !found || existing.Version != newVersion {
		_, err = tx.Exec(ctx, `
			INSERT INTO memory_page_revisions (
				page_id, org_id, version_sha, parent_version, body_md,
				change_source, dream_run_id, actor_user_id, summary
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		`, page.ID, req.Scope.OrgID, newVersion, parentVersion, parsed.Raw, changeSource, req.DreamRunID, req.ActorUserID, req.Summary)
		if err != nil {
			return schema.Page{}, err
		}
	}

	if err := indexPageTx(ctx, tx, page, parsed, noise.IsNoise); err != nil {
		return schema.Page{}, err
	}

	if req.EnqueueIngest {
		status := "pending"
		if noise.IsNoise {
			status = "filtered_noise"
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO memory_ingest_queue (
				org_id, scope_type, scope_id, page_id, slug,
				provider, external_key, noise_score, noise_reason, status, pending_at
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, now())
			ON CONFLICT (org_id, scope_type, scope_id, slug) DO UPDATE SET
				page_id = EXCLUDED.page_id,
				provider = CASE WHEN EXCLUDED.provider <> '' THEN EXCLUDED.provider ELSE memory_ingest_queue.provider END,
				external_key = CASE WHEN EXCLUDED.external_key <> '' THEN EXCLUDED.external_key ELSE memory_ingest_queue.external_key END,
				noise_score = EXCLUDED.noise_score,
				noise_reason = EXCLUDED.noise_reason,
				status = CASE WHEN memory_ingest_queue.status = 'processing' THEN 'processing' ELSE EXCLUDED.status END,
				pending_at = now()
		`, req.Scope.OrgID, string(req.Scope.ScopeType), req.Scope.ScopeID, page.ID, slug, req.Provider, req.ExternalKey, noise.Score, noise.Reason, status)
		if err != nil {
			return schema.Page{}, err
		}
	}

	return page, nil
}

func (s *Store) GetPage(ctx context.Context, scope schema.Scope, rawSlug string, includeHistorical bool) (schema.Page, error) {
	if !schema.ValidScope(scope) {
		return schema.Page{}, schema.ErrInvalidScope
	}
	slug, err := schema.CleanSlug(rawSlug)
	if err != nil {
		return schema.Page{}, err
	}
	row := s.pool.QueryRow(ctx, `
		SELECT id, slug, lane, title, aliases_jsonb, frontmatter_jsonb,
			body_md, body_chars, version_sha, source_occurred_at, superseded_by,
			updated_by, created_at, updated_at
		FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND slug = $4 AND deleted_at IS NULL
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug)
	p, err := scanPageRow(row, scope)
	if errors.Is(err, pgx.ErrNoRows) {
		suggestions, _ := s.suggestSlugs(ctx, scope, slug, 5)
		return schema.Page{}, &schema.NotFoundError{Slug: slug, Suggestions: suggestions}
	}
	if err != nil {
		return schema.Page{}, err
	}

	p.Links, p.Backlinks, err = s.loadPageLinks(ctx, scope, p.Slug, includeHistorical)
	if err != nil {
		return schema.Page{}, err
	}
	return p, nil
}

func (s *Store) ListPages(ctx context.Context, opts schema.ListOptions) ([]schema.PageSummary, error) {
	if len(opts.Scopes) == 0 {
		return nil, nil
	}
	for _, sc := range opts.Scopes {
		if !schema.ValidScope(sc) {
			return nil, schema.ErrInvalidScope
		}
	}
	limit := opts.Limit
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	offset := max(0, opts.Offset)

	scopeClause, args := buildScopeFilter("p", opts.Scopes, 1)
	conds := []string{"p.deleted_at IS NULL", scopeClause}
	if prefix := strings.TrimSpace(opts.Prefix); prefix != "" {
		clean := strings.ToLower(strings.Trim(strings.ReplaceAll(prefix, "\\", "/"), "/"))
		args = append(args, clean+"%")
		conds = append(conds, fmt.Sprintf("p.slug LIKE $%d", len(args)))
	}
	if lane := strings.TrimSpace(opts.Lane); lane != "" {
		args = append(args, strings.ToLower(lane))
		conds = append(conds, fmt.Sprintf("p.lane = $%d", len(args)))
	}
	if status := strings.TrimSpace(opts.TaskStatus); status != "" {
		if status == "open" {
			conds = append(conds, "p.lane = 'tasks' AND COALESCE(p.frontmatter_jsonb->>'status', 'not-started') <> 'done'")
		} else if status != "all" {
			args = append(args, status)
			conds = append(conds, fmt.Sprintf("p.lane = 'tasks' AND p.frontmatter_jsonb->>'status' = $%d", len(args)))
		}
	}
	args = append(args, limit, offset)
	query := fmt.Sprintf(`
		SELECT p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title, p.body_chars, p.version_sha,
			COALESCE(p.frontmatter_jsonb->>'status', ''), p.source_occurred_at, p.updated_at
		FROM memory_pages p
		WHERE %s
		ORDER BY p.updated_at DESC, p.slug ASC
		LIMIT $%d OFFSET $%d
	`, strings.Join(conds, " AND "), len(args)-1, len(args))

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []schema.PageSummary
	for rows.Next() {
		var item schema.PageSummary
		var st string
		if err := rows.Scan(
			&item.Scope.OrgID, &st, &item.Scope.ScopeID,
			&item.Slug, &item.Lane, &item.Title, &item.BodyChars, &item.Version,
			&item.TaskStatus, &item.SourceOccurredAt, &item.UpdatedAt,
		); err != nil {
			return nil, err
		}
		item.Scope.ScopeType = schema.ScopeType(st)
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Store) loadPageLinks(ctx context.Context, scope schema.Scope, slug string, includeHistorical bool) ([]schema.LinkRef, []schema.LinkRef, error) {
	activeClause := "AND valid_until IS NULL"
	if includeHistorical {
		activeClause = ""
	}
	outRows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id, from_slug, to_slug, link_type, link_source, epistemic_kind, confidence,
			valid_from, valid_until, display, context
		FROM memory_links
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND from_slug = $4 %s
		ORDER BY valid_until IS NOT NULL, link_source, to_slug
		LIMIT 200
	`, activeClause), scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug)
	if err != nil {
		return nil, nil, err
	}
	outgoing, err := scanLinkRefs(outRows, false)
	outRows.Close()
	if err != nil {
		return nil, nil, err
	}

	inRows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT id, from_slug, to_slug, link_type, link_source, epistemic_kind, confidence,
			valid_from, valid_until, display, context
		FROM memory_links
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND to_slug = $4 %s
		ORDER BY valid_until IS NOT NULL, link_source, from_slug
		LIMIT 200
	`, activeClause), scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug)
	if err != nil {
		return nil, nil, err
	}
	incoming, err := scanLinkRefs(inRows, true)
	inRows.Close()
	return outgoing, incoming, err
}

func scanLinkRefs(rows pgx.Rows, incoming bool) ([]schema.LinkRef, error) {
	var out []schema.LinkRef
	for rows.Next() {
		var r schema.LinkRef
		var fromSlug, toSlug, ep string
		if err := rows.Scan(
			&r.ID, &fromSlug, &toSlug, &r.Type, &r.Source, &ep,
			&r.Confidence, &r.ValidFrom, &r.ValidUntil, &r.Display, &r.Context,
		); err != nil {
			return nil, err
		}
		r.FromSlug = fromSlug
		if incoming {
			r.Slug = fromSlug
		} else {
			r.Slug = toSlug
		}
		r.EpistemicKind = schema.EpistemicKind(ep)
		r.Historical = r.ValidUntil != nil
		out = append(out, r)
	}
	return out, rows.Err()
}

func lockPageSlugTx(ctx context.Context, tx pgx.Tx, scope schema.Scope, slug string) error {
	scopeKey := scope.OrgID + ":" + string(scope.ScopeType) + ":" + scope.ScopeID
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`, scopeKey, slug)
	return err
}

func loadPageForUpdate(ctx context.Context, tx pgx.Tx, scope schema.Scope, slug string) (schema.Page, bool, error) {
	row := tx.QueryRow(ctx, `
		SELECT id, slug, lane, title, aliases_jsonb, frontmatter_jsonb,
			body_md, body_chars, version_sha, source_occurred_at, superseded_by,
			updated_by, created_at, updated_at
		FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND slug = $4 AND deleted_at IS NULL
		FOR UPDATE
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug)
	p, err := scanPageRow(row, scope)
	if errors.Is(err, pgx.ErrNoRows) {
		return schema.Page{}, false, nil
	}
	if err != nil {
		return schema.Page{}, false, err
	}
	return p, true, nil
}

func scanPageRow(row pgx.Row, scope schema.Scope) (schema.Page, error) {
	var p schema.Page
	var rawAliases, rawFM []byte
	if err := row.Scan(
		&p.ID, &p.Slug, &p.Lane, &p.Title, &rawAliases, &rawFM,
		&p.BodyMD, &p.BodyChars, &p.Version, &p.SourceOccurredAt, &p.SupersededBy,
		&p.UpdatedBy, &p.CreatedAt, &p.UpdatedAt,
	); err != nil {
		return schema.Page{}, err
	}
	p.Scope = scope
	_ = json.Unmarshal(rawAliases, &p.Aliases)
	_ = json.Unmarshal(rawFM, &p.Frontmatter)
	return p, nil
}

func nonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
