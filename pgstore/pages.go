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

	var page schema.Page
	var rawAliases, rawFM []byte
	err = tx.QueryRow(ctx, `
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
	).Scan(
		&page.ID, &page.Slug, &page.Lane, &page.Title, &rawAliases, &rawFM,
		&page.BodyMD, &page.BodyChars, &page.Version, &page.SourceOccurredAt, &page.SupersededBy,
		&page.UpdatedBy, &page.CreatedAt, &page.UpdatedAt,
	)
	if err != nil {
		return schema.Page{}, err
	}
	page.Scope = req.Scope
	_ = json.Unmarshal(rawAliases, &page.Aliases)
	_ = json.Unmarshal(rawFM, &page.Frontmatter)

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

func indexPageTx(ctx context.Context, tx pgx.Tx, page schema.Page, parsed markdown.ParsedPage, isNoise bool) error {
	// Horizons and dream bookkeeping stay readable by slug and excluded from search chunks.
	skipSearch := page.Lane == "horizon" || page.Lane == "dreams"

	if _, err := tx.Exec(ctx, `DELETE FROM memory_chunks WHERE page_id = $1`, page.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM memory_aliases WHERE page_id = $1`, page.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM memory_unresolved_links WHERE from_page_id = $1`, page.ID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM memory_links WHERE from_page_id = $1 AND link_source IN ('explicit', 'frontmatter', 'relationship')`, page.ID); err != nil {
		return err
	}

	occurred := page.UpdatedAt
	if page.SourceOccurredAt != nil {
		occurred = *page.SourceOccurredAt
	}

	if !skipSearch {
		aliasHeader := strings.Join(parsed.Aliases, " ")
		for _, ch := range parsed.Chunks {
			_, err := tx.Exec(ctx, `
				INSERT INTO memory_chunks (
					page_id, chunk_index, org_id, scope_type, scope_id,
					lane, slug, title, body, body_hash, tsv, is_noise, source_occurred_at
				) VALUES (
					$1, $2, $3, $4, $5,
					$6, $7, $8, $9, $10,
					setweight(to_tsvector('simple', $11), 'A') ||
					setweight(to_tsvector('english', $11), 'A') ||
					setweight(to_tsvector('simple', $12), 'B') ||
					setweight(to_tsvector('english', $12), 'B') ||
					setweight(to_tsvector('simple', $9), 'C') ||
					setweight(to_tsvector('english', $9), 'C'),
					$13, $14
				)
			`,
				page.ID, ch.Index, page.Scope.OrgID, string(page.Scope.ScopeType), page.Scope.ScopeID,
				page.Lane, page.Slug, page.Title, ch.Body, ch.BodyHash,
				page.Title+" "+aliasHeader, ch.Headings,
				isNoise, occurred,
			)
			if err != nil {
				return err
			}
		}

		if !isNoise && page.Lane != "source" {
			for _, alias := range parsed.Aliases {
				norm := markdown.NormalizeAlias(alias)
				if norm == "" {
					continue
				}
				_, err := tx.Exec(ctx, `
					INSERT INTO memory_aliases (page_id, org_id, scope_type, scope_id, slug, alias, normalized_alias)
					VALUES ($1, $2, $3, $4, $5, $6, $7)
					ON CONFLICT (page_id, normalized_alias) DO NOTHING
				`, page.ID, page.Scope.OrgID, string(page.Scope.ScopeType), page.Scope.ScopeID, page.Slug, alias, norm)
				if err != nil {
					return err
				}
			}
		}
	}

	for _, link := range parsed.Links {
		resolved, reason, err := resolveLinkTargetTx(ctx, tx, page.Scope, link.TargetSlug)
		if err != nil {
			return err
		}
		if resolved == "" {
			_, err = tx.Exec(ctx, `
				INSERT INTO memory_unresolved_links (from_page_id, org_id, scope_type, scope_id, from_slug, target_slug, reason, context)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
				ON CONFLICT (from_page_id, target_slug) DO UPDATE SET
					reason = EXCLUDED.reason,
					context = EXCLUDED.context
			`, page.ID, page.Scope.OrgID, string(page.Scope.ScopeType), page.Scope.ScopeID, page.Slug, link.TargetSlug, reason, link.Context)
			if err != nil {
				return err
			}
			continue
		}
		if resolved == page.Slug {
			continue
		}
		ep := link.EpistemicKind
		if ep == "" {
			ep = schema.EpistemicFact
		}
		conf := link.Confidence
		if conf <= 0 {
			conf = 1.0
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO memory_links (
				org_id, scope_type, scope_id, from_page_id, from_slug, to_slug,
				link_type, link_source, epistemic_kind, confidence,
				valid_from, valid_until, display, context
			) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
			ON CONFLICT (from_page_id, to_slug, link_type, link_source, COALESCE(valid_from, '0001-01-01 00:00:00+00'::timestamptz))
			DO UPDATE SET
				valid_until = EXCLUDED.valid_until,
				epistemic_kind = EXCLUDED.epistemic_kind,
				confidence = EXCLUDED.confidence,
				display = EXCLUDED.display,
				context = EXCLUDED.context
		`,
			page.Scope.OrgID, string(page.Scope.ScopeType), page.Scope.ScopeID,
			page.ID, page.Slug, resolved,
			link.LinkType, link.LinkSource, string(ep), conf,
			link.ValidFrom, link.ValidUntil, link.Display, link.Context,
		)
		if err != nil {
			return err
		}
	}

	// Auto-repair any previously unresolved links targeting this slug.
	if err := repairUnresolvedTargetingTx(ctx, tx, page.Scope, page.Slug); err != nil {
		return err
	}
	return nil
}

func resolveLinkTargetTx(ctx context.Context, tx pgx.Tx, scope schema.Scope, target string) (string, string, error) {
	var foundSlug string
	err := tx.QueryRow(ctx, `
		SELECT slug FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND slug = $4 AND deleted_at IS NULL
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, target).Scan(&foundSlug)
	if err == nil {
		return foundSlug, "", nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", "", err
	}

	norm := markdown.NormalizeAlias(target)
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT slug FROM memory_aliases
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND normalized_alias = $4
		LIMIT 2
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, norm)
	if err != nil {
		return "", "", err
	}
	defer rows.Close()

	var matches []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			return "", "", err
		}
		matches = append(matches, s)
	}
	if err := rows.Err(); err != nil {
		return "", "", err
	}
	switch len(matches) {
	case 0:
		return "", "dangling", nil
	case 1:
		return matches[0], "", nil
	default:
		return "", "ambiguous", nil
	}
}

func repairUnresolvedTargetingTx(ctx context.Context, tx pgx.Tx, scope schema.Scope, slug string) error {
	rows, err := tx.Query(ctx, `
		DELETE FROM memory_unresolved_links
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND target_slug = $4
		RETURNING from_page_id, from_slug, context
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug)
	if err != nil {
		return err
	}
	type repaired struct {
		fromPageID int64
		fromSlug   string
		context    string
	}
	var list []repaired
	seenPages := map[int64]bool{}
	for rows.Next() {
		var r repaired
		if err := rows.Scan(&r.fromPageID, &r.fromSlug, &r.context); err != nil {
			rows.Close()
			return err
		}
		if !seenPages[r.fromPageID] {
			seenPages[r.fromPageID] = true
			list = append(list, r)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, r := range list {
		if r.fromSlug == slug {
			continue
		}
		var bodyMD string
		if err := tx.QueryRow(ctx, `SELECT body_md FROM memory_pages WHERE id = $1 AND deleted_at IS NULL`, r.fromPageID).Scan(&bodyMD); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return err
		}
		parsed := markdown.Parse(r.fromSlug, bodyMD)
		repairedAny := false
		for _, link := range parsed.Links {
			resolved, _, err := resolveLinkTargetTx(ctx, tx, scope, link.TargetSlug)
			if err != nil {
				return err
			}
			if resolved != slug {
				continue
			}
			ep := link.EpistemicKind
			if ep == "" {
				ep = schema.EpistemicFact
			}
			conf := link.Confidence
			if conf <= 0 {
				conf = 1.0
			}
			_, err = tx.Exec(ctx, `
				INSERT INTO memory_links (
					org_id, scope_type, scope_id, from_page_id, from_slug, to_slug,
					link_type, link_source, epistemic_kind, confidence,
					valid_from, valid_until, display, context
				) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
				ON CONFLICT (from_page_id, to_slug, link_type, link_source, COALESCE(valid_from, '0001-01-01 00:00:00+00'::timestamptz))
				DO UPDATE SET
					valid_until = EXCLUDED.valid_until,
					epistemic_kind = EXCLUDED.epistemic_kind,
					confidence = EXCLUDED.confidence,
					display = EXCLUDED.display,
					context = EXCLUDED.context
			`,
				scope.OrgID, string(scope.ScopeType), scope.ScopeID,
				r.fromPageID, r.fromSlug, slug,
				link.LinkType, link.LinkSource, string(ep), conf,
				link.ValidFrom, link.ValidUntil, link.Display, link.Context,
			)
			if err != nil {
				return err
			}
			repairedAny = true
		}
		if !repairedAny {
			_, err := tx.Exec(ctx, `
				INSERT INTO memory_links (
					org_id, scope_type, scope_id, from_page_id, from_slug, to_slug,
					link_type, link_source, epistemic_kind, confidence, context
				) VALUES ($1, $2, $3, $4, $5, $6, 'reference', 'explicit', 'fact', 1.0, $7)
				ON CONFLICT DO NOTHING
			`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, r.fromPageID, r.fromSlug, slug, r.context)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func lockPageSlugTx(ctx context.Context, tx pgx.Tx, scope schema.Scope, slug string) error {
	scopeKey := scope.OrgID + ":" + string(scope.ScopeType) + ":" + scope.ScopeID
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`, scopeKey, slug)
	return err
}

func loadPageForUpdate(ctx context.Context, tx pgx.Tx, scope schema.Scope, slug string) (schema.Page, bool, error) {
	var p schema.Page
	var rawAliases, rawFM []byte
	err := tx.QueryRow(ctx, `
		SELECT id, slug, lane, title, aliases_jsonb, frontmatter_jsonb,
			body_md, body_chars, version_sha, source_occurred_at, superseded_by,
			updated_by, created_at, updated_at
		FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND slug = $4 AND deleted_at IS NULL
		FOR UPDATE
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug).Scan(
		&p.ID, &p.Slug, &p.Lane, &p.Title, &rawAliases, &rawFM,
		&p.BodyMD, &p.BodyChars, &p.Version, &p.SourceOccurredAt, &p.SupersededBy,
		&p.UpdatedBy, &p.CreatedAt, &p.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return schema.Page{}, false, nil
	}
	if err != nil {
		return schema.Page{}, false, err
	}
	p.Scope = scope
	_ = json.Unmarshal(rawAliases, &p.Aliases)
	_ = json.Unmarshal(rawFM, &p.Frontmatter)
	return p, true, nil
}

func (s *Store) GetPage(ctx context.Context, scope schema.Scope, rawSlug string, includeHistorical bool) (schema.Page, error) {
	if !schema.ValidScope(scope) {
		return schema.Page{}, schema.ErrInvalidScope
	}
	slug, err := schema.CleanSlug(rawSlug)
	if err != nil {
		return schema.Page{}, err
	}
	var p schema.Page
	var rawAliases, rawFM []byte
	err = s.pool.QueryRow(ctx, `
		SELECT id, slug, lane, title, aliases_jsonb, frontmatter_jsonb,
			body_md, body_chars, version_sha, source_occurred_at, superseded_by,
			updated_by, created_at, updated_at
		FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND slug = $4 AND deleted_at IS NULL
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug).Scan(
		&p.ID, &p.Slug, &p.Lane, &p.Title, &rawAliases, &rawFM,
		&p.BodyMD, &p.BodyChars, &p.Version, &p.SourceOccurredAt, &p.SupersededBy,
		&p.UpdatedBy, &p.CreatedAt, &p.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		suggestions, _ := s.suggestSlugs(ctx, scope, slug, 5)
		return schema.Page{}, &schema.NotFoundError{Slug: slug, Suggestions: suggestions}
	}
	if err != nil {
		return schema.Page{}, err
	}
	p.Scope = scope
	_ = json.Unmarshal(rawAliases, &p.Aliases)
	_ = json.Unmarshal(rawFM, &p.Frontmatter)

	p.Links, p.Backlinks, err = s.loadPageLinks(ctx, scope, p.Slug, includeHistorical)
	if err != nil {
		return schema.Page{}, err
	}
	return p, nil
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
	defer outRows.Close()

	var outgoing []schema.LinkRef
	for outRows.Next() {
		var r schema.LinkRef
		var ep string
		if err := outRows.Scan(&r.ID, &r.FromSlug, &r.Slug, &r.Type, &r.Source, &ep, &r.Confidence, &r.ValidFrom, &r.ValidUntil, &r.Display, &r.Context); err != nil {
			return nil, nil, err
		}
		r.EpistemicKind = schema.EpistemicKind(ep)
		r.Historical = r.ValidUntil != nil
		outgoing = append(outgoing, r)
	}
	if err := outRows.Err(); err != nil {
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
	defer inRows.Close()

	var incoming []schema.LinkRef
	for inRows.Next() {
		var r schema.LinkRef
		var toSlug, ep string
		if err := inRows.Scan(&r.ID, &r.Slug, &toSlug, &r.Type, &r.Source, &ep, &r.Confidence, &r.ValidFrom, &r.ValidUntil, &r.Display, &r.Context); err != nil {
			return nil, nil, err
		}
		r.FromSlug = r.Slug
		r.EpistemicKind = schema.EpistemicKind(ep)
		r.Historical = r.ValidUntil != nil
		incoming = append(incoming, r)
	}
	return outgoing, incoming, inRows.Err()
}

func (s *Store) suggestSlugs(ctx context.Context, scope schema.Scope, slug string, limit int) ([]string, error) {
	norm := markdown.NormalizeAlias(strings.ReplaceAll(slug, "/", " "))
	rows, err := s.pool.Query(ctx, `
		SELECT slug FROM (
			SELECT slug, GREATEST(similarity(slug, $4), similarity(title, $5)) AS sim
			FROM memory_pages
			WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND deleted_at IS NULL
		) ranked
		WHERE sim > 0.15
		ORDER BY sim DESC, slug ASC
		LIMIT $6
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug, norm, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var found string
		if err := rows.Scan(&found); err != nil {
			return nil, err
		}
		out = append(out, found)
	}
	return out, rows.Err()
}

func (s *Store) ListPages(ctx context.Context, opts schema.ListOptions) ([]schema.PageSummary, error) {
	if len(opts.Scopes) == 0 {
		return nil, nil
	}
	limit := opts.Limit
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	offset := max(0, opts.Offset)

	var (
		args       []any
		scopeConds []string
	)
	for _, sc := range opts.Scopes {
		if !schema.ValidScope(sc) {
			return nil, schema.ErrInvalidScope
		}
		base := len(args) + 1
		scopeConds = append(scopeConds, fmt.Sprintf("(org_id = $%d AND scope_type = $%d AND scope_id = $%d)", base, base+1, base+2))
		args = append(args, sc.OrgID, string(sc.ScopeType), sc.ScopeID)
	}

	conds := []string{
		"deleted_at IS NULL",
		"(" + strings.Join(scopeConds, " OR ") + ")",
	}
	if prefix := strings.TrimSpace(opts.Prefix); prefix != "" {
		clean := strings.ToLower(strings.Trim(strings.ReplaceAll(prefix, "\\", "/"), "/"))
		args = append(args, clean+"%")
		conds = append(conds, fmt.Sprintf("slug LIKE $%d", len(args)))
	}
	if lane := strings.TrimSpace(opts.Lane); lane != "" {
		args = append(args, strings.ToLower(lane))
		conds = append(conds, fmt.Sprintf("lane = $%d", len(args)))
	}
	if status := strings.TrimSpace(opts.TaskStatus); status != "" {
		if status == "open" {
			conds = append(conds, "lane = 'tasks' AND COALESCE(frontmatter_jsonb->>'status', 'not-started') <> 'done'")
		} else if status != "all" {
			args = append(args, status)
			conds = append(conds, fmt.Sprintf("lane = 'tasks' AND frontmatter_jsonb->>'status' = $%d", len(args)))
		}
	}
	args = append(args, limit, offset)
	query := fmt.Sprintf(`
		SELECT org_id, scope_type, scope_id, slug, lane, title, body_chars, version_sha,
			COALESCE(frontmatter_jsonb->>'status', ''), source_occurred_at, updated_at
		FROM memory_pages
		WHERE %s
		ORDER BY updated_at DESC, slug ASC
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

func (s *Store) ListRevisions(ctx context.Context, scope schema.Scope, rawSlug string, limit int) ([]schema.Revision, error) {
	if !schema.ValidScope(scope) {
		return nil, schema.ErrInvalidScope
	}
	slug, err := schema.CleanSlug(rawSlug)
	if err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.page_id, r.version_sha, r.parent_version, r.body_md,
			r.change_source, r.dream_run_id, r.actor_user_id, r.summary, r.created_at
		FROM memory_page_revisions r
		JOIN memory_pages p ON p.id = r.page_id
		WHERE p.org_id = $1 AND p.scope_type = $2 AND p.scope_id = $3 AND p.slug = $4
		ORDER BY r.id DESC
		LIMIT $5
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []schema.Revision
	for rows.Next() {
		var r schema.Revision
		if err := rows.Scan(&r.ID, &r.PageID, &r.Version, &r.ParentVersion, &r.BodyMD, &r.ChangeSource, &r.DreamRunID, &r.ActorUserID, &r.Summary, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) RollbackPage(ctx context.Context, scope schema.Scope, rawSlug string, revisionID int64, actorUserID string) (schema.Page, error) {
	if !schema.ValidScope(scope) {
		return schema.Page{}, schema.ErrInvalidScope
	}
	slug, err := schema.CleanSlug(rawSlug)
	if err != nil {
		return schema.Page{}, err
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return schema.Page{}, err
	}
	defer tx.Rollback(ctx)

	var bodyMD string
	err = tx.QueryRow(ctx, `
		SELECT r.body_md
		FROM memory_page_revisions r
		JOIN memory_pages p ON p.id = r.page_id
		WHERE r.id = $1 AND p.org_id = $2 AND p.scope_type = $3 AND p.scope_id = $4 AND p.slug = $5
	`, revisionID, scope.OrgID, string(scope.ScopeType), scope.ScopeID, slug).Scan(&bodyMD)
	if errors.Is(err, pgx.ErrNoRows) {
		return schema.Page{}, schema.ErrNotFound
	}
	if err != nil {
		return schema.Page{}, err
	}
	page, err := s.writePageTx(ctx, tx, slug, schema.WriteRequest{
		Scope:         scope,
		Slug:          slug,
		Content:       bodyMD,
		ChangeSource:  "revert",
		ActorUserID:   actorUserID,
		Summary:       fmt.Sprintf("rollback to revision %d", revisionID),
		AllowLongTerm: true,
	})
	if err != nil {
		return schema.Page{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return schema.Page{}, err
	}
	return page, nil
}

// RollbackDreamRun atomically restores every page edited by dreamRunID back to
// its pre-dream parent_version (or soft-deletes pages newly created by that run)
// and marks the dream run rolled_back.
func (s *Store) RollbackDreamRun(ctx context.Context, orgID, dreamRunID, actorUserID string) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	var scopeType, scopeID string
	err = tx.QueryRow(ctx, `
		SELECT scope_type, scope_id
		FROM memory_dream_runs
		WHERE id = $1 AND org_id = $2
		FOR UPDATE
	`, dreamRunID, orgID).Scan(&scopeType, &scopeID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, schema.ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	scope := schema.Scope{OrgID: orgID, ScopeType: schema.ScopeType(scopeType), ScopeID: scopeID}

	// Find the earliest revision produced by this dream run per page.
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT ON (r.page_id) r.page_id, p.slug, r.parent_version
		FROM memory_page_revisions r
		JOIN memory_pages p ON p.id = r.page_id
		WHERE r.org_id = $1 AND r.dream_run_id = $2
		ORDER BY r.page_id, r.id ASC
	`, orgID, dreamRunID)
	if err != nil {
		return 0, err
	}
	type target struct {
		pageID        int64
		slug          string
		parentVersion string
	}
	var targets []target
	for rows.Next() {
		var t target
		if err := rows.Scan(&t.pageID, &t.slug, &t.parentVersion); err != nil {
			rows.Close()
			return 0, err
		}
		targets = append(targets, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	reverted := 0
	for _, t := range targets {
		if t.parentVersion == "" {
			if err := softDeletePageTx(ctx, tx, t.pageID); err != nil {
				return 0, err
			}
			reverted++
			continue
		}
		var prevBody string
		err := tx.QueryRow(ctx, `
			SELECT body_md FROM memory_page_revisions
			WHERE page_id = $1 AND version_sha = $2
			ORDER BY id DESC
			LIMIT 1
		`, t.pageID, t.parentVersion).Scan(&prevBody)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return 0, err
		}
		if _, err := s.writePageTx(ctx, tx, t.slug, schema.WriteRequest{
			Scope:         scope,
			Slug:          t.slug,
			Content:       prevBody,
			ChangeSource:  "revert",
			ActorUserID:   actorUserID,
			Summary:       "rollback dream run " + dreamRunID,
			AllowLongTerm: true,
		}); err != nil {
			return 0, err
		}
		reverted++
	}

	// Restore any bi-temporal edges invalidated by pages written during this dream run.
	_, err = tx.Exec(ctx, `
		UPDATE memory_links
		SET valid_until = NULL, invalidated_by_page_id = NULL
		WHERE org_id = $1 AND invalidated_by_page_id IN (
			SELECT DISTINCT page_id FROM memory_page_revisions WHERE org_id = $1 AND dream_run_id = $2
		)
	`, orgID, dreamRunID)
	if err != nil {
		return 0, err
	}

	// Re-open sources settled by this dream run so they can be re-processed cleanly.
	_, err = tx.Exec(ctx, `
		UPDATE memory_ingest_queue
		SET status = 'pending', dream_run_id = '', settled_at = NULL, leased_until = NULL
		WHERE org_id = $1 AND dream_run_id = $2 AND status = 'settled'
	`, orgID, dreamRunID)
	if err != nil {
		return 0, err
	}

	_, err = tx.Exec(ctx, `
		UPDATE memory_dream_runs
		SET status = 'rolled_back', finished_at = now()
		WHERE id = $1 AND org_id = $2
	`, dreamRunID, orgID)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return reverted, nil
}

func softDeletePageTx(ctx context.Context, tx pgx.Tx, pageID int64) error {
	if _, err := tx.Exec(ctx, `UPDATE memory_pages SET deleted_at = now(), updated_at = now() WHERE id = $1`, pageID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM memory_chunks WHERE page_id = $1`, pageID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM memory_aliases WHERE page_id = $1`, pageID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM memory_links WHERE from_page_id = $1`, pageID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM memory_unresolved_links WHERE from_page_id = $1`, pageID)
	return err
}

func nonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
