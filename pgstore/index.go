package pgstore

import (
	"context"
	"errors"
	"strings"

	"github.com/cambridgeadvancedsystems/jaz-memory/markdown"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"github.com/jackc/pgx/v5"
)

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

		// Keep memory_aliases strictly as an entity gazetteer (exclude raw sources & noise).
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
		if err := upsertLinkTx(ctx, tx, page.Scope, page.ID, page.Slug, resolved, link); err != nil {
			return err
		}
	}

	// Auto-repair any previously unresolved links targeting this slug (preserving typed edges).
	return repairUnresolvedTargetingTx(ctx, tx, page.Scope, page.Slug)
}

func upsertLinkTx(ctx context.Context, tx pgx.Tx, scope schema.Scope, fromPageID int64, fromSlug, toSlug string, link markdown.ParsedLink) error {
	ep := link.EpistemicKind
	if ep == "" {
		ep = schema.EpistemicFact
	}
	conf := link.Confidence
	if conf <= 0 {
		conf = 1.0
	}
	_, err := tx.Exec(ctx, `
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
		fromPageID, fromSlug, toSlug,
		link.LinkType, link.LinkSource, string(ep), conf,
		link.ValidFrom, link.ValidUntil, link.Display, link.Context,
	)
	return err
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
			if err := upsertLinkTx(ctx, tx, scope, r.fromPageID, r.fromSlug, slug, link); err != nil {
				return err
			}
			repairedAny = true
		}
		if !repairedAny {
			fallback := markdown.ParsedLink{
				TargetSlug:    slug,
				LinkType:      "reference",
				LinkSource:    "explicit",
				EpistemicKind: schema.EpistemicFact,
				Confidence:    1.0,
				Context:       r.context,
			}
			if err := upsertLinkTx(ctx, tx, scope, r.fromPageID, r.fromSlug, slug, fallback); err != nil {
				return err
			}
		}
	}
	return nil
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
