package pgstore

import (
	"context"
	"strings"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

// InvalidateEdge sets valid_until on an active bi-temporal link instead of deleting it,
// preserving full point-in-time history while excluding it from default active search.
func (s *Store) InvalidateEdge(ctx context.Context, scope schema.Scope, fromSlug, toSlug, linkType string, validUntil time.Time, invalidatedByPageID *int64) (int64, error) {
	if !schema.ValidScope(scope) {
		return 0, schema.ErrInvalidScope
	}
	fromClean, err := schema.CleanSlug(fromSlug)
	if err != nil {
		return 0, err
	}
	toClean, err := schema.CleanSlug(toSlug)
	if err != nil {
		return 0, err
	}
	if validUntil.IsZero() {
		validUntil = time.Now().UTC()
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE memory_links
		SET valid_until = $7, invalidated_by_page_id = $8
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
			AND from_slug = $4 AND to_slug = $5
			AND ($6 = '' OR link_type = $6)
			AND valid_until IS NULL
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, fromClean, toClean, strings.TrimSpace(linkType), validUntil.UTC(), invalidatedByPageID)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// AddTypedEdge inserts or updates a bi-temporal edge (used by dream for relationship
// promotion, contradiction linking, or fact supersession).
func (s *Store) AddTypedEdge(ctx context.Context, scope schema.Scope, fromSlug, toSlug, linkType, linkSource string, epistemic schema.EpistemicKind, validFrom, validUntil *time.Time, contextText string) error {
	if !schema.ValidScope(scope) {
		return schema.ErrInvalidScope
	}
	fromClean, err := schema.CleanSlug(fromSlug)
	if err != nil {
		return err
	}
	toClean, err := schema.CleanSlug(toSlug)
	if err != nil {
		return err
	}
	if fromClean == toClean {
		return nil
	}
	var fromPageID int64
	err = s.pool.QueryRow(ctx, `
		SELECT id FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND slug = $4 AND deleted_at IS NULL
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, fromClean).Scan(&fromPageID)
	if err != nil {
		return err
	}
	if epistemic == "" {
		epistemic = schema.EpistemicFact
	}
	if linkSource == "" {
		linkSource = "dream"
	}
	_, err = s.pool.Exec(ctx, `
		INSERT INTO memory_links (
			org_id, scope_type, scope_id, from_page_id, from_slug, to_slug,
			link_type, link_source, epistemic_kind, confidence,
			valid_from, valid_until, context
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 1.0, $10, $11, $12)
		ON CONFLICT (from_page_id, to_slug, link_type, link_source, COALESCE(valid_from, '0001-01-01 00:00:00+00'::timestamptz))
		DO UPDATE SET
			valid_until = EXCLUDED.valid_until,
			epistemic_kind = EXCLUDED.epistemic_kind,
			context = EXCLUDED.context
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, fromPageID, fromClean, toClean, linkType, linkSource, string(epistemic), validFrom, validUntil, contextText)
	return err
}

// BackfillCanonicalMentions attaches mention edges to existing pages that contain
// aliasText using the pg_trgm GIN index—without rebuilding any unrelated pages.
func (s *Store) BackfillCanonicalMentions(ctx context.Context, scope schema.Scope, targetSlug, aliasText string, maxMatches int) (int64, error) {
	if !schema.ValidScope(scope) {
		return 0, schema.ErrInvalidScope
	}
	aliasText = strings.TrimSpace(aliasText)
	if len([]rune(aliasText)) < 4 {
		return 0, nil
	}
	if maxMatches <= 0 || maxMatches > 500 {
		maxMatches = 200
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO memory_links (
			org_id, scope_type, scope_id, from_page_id, from_slug, to_slug,
			link_type, link_source, epistemic_kind, confidence, display, context
		)
		SELECT DISTINCT ON (c.page_id)
			$1, $2, $3, c.page_id, c.slug, $4,
			'mention', 'mention', 'fact', 0.85, $5, LEFT(c.body, 220)
		FROM memory_chunks c
		WHERE c.org_id = $1 AND c.scope_type = $2 AND c.scope_id = $3
			AND c.slug <> $4
			AND NOT c.is_noise
			AND c.body ILIKE '%' || $5 || '%'
		LIMIT $6
		ON CONFLICT DO NOTHING
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, targetSlug, aliasText, maxMatches)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
