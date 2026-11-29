package pgstore

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"github.com/jackc/pgx/v5"
)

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
// its pre-dream parent_version (or soft-deletes pages newly created by that run),
// cleans up dream-added edges and invalidations, re-opens settled sources,
// and marks the dream run rolled_back.
func (s *Store) RollbackDreamRun(ctx context.Context, orgID, dreamRunID, actorUserID string) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	var (
		scopeType  string
		scopeID    string
		startedAt  time.Time
		finishedAt *time.Time
	)
	err = tx.QueryRow(ctx, `
		SELECT scope_type, scope_id, started_at, finished_at
		FROM memory_dream_runs
		WHERE id = $1 AND org_id = $2
		FOR UPDATE
	`, dreamRunID, orgID).Scan(&scopeType, &scopeID, &startedAt, &finishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, schema.ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	scope := schema.Scope{OrgID: orgID, ScopeType: schema.ScopeType(scopeType), ScopeID: scopeID}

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

	// Remove dream-sourced edges (e.g. contradictions) created during this run's execution window.
	windowEnd := time.Now().UTC()
	if finishedAt != nil {
		windowEnd = finishedAt.UTC().Add(time.Second)
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM memory_links
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
			AND link_source = 'dream'
			AND ingested_at >= $4 AND ingested_at <= $5
	`, orgID, scopeType, scopeID, startedAt.UTC(), windowEnd); err != nil {
		return 0, err
	}

	// Restore any bi-temporal edges invalidated by pages written during this dream run.
	if _, err := tx.Exec(ctx, `
		UPDATE memory_links
		SET valid_until = NULL, invalidated_by_page_id = NULL
		WHERE org_id = $1 AND invalidated_by_page_id IN (
			SELECT DISTINCT page_id FROM memory_page_revisions WHERE org_id = $1 AND dream_run_id = $2
		)
	`, orgID, dreamRunID); err != nil {
		return 0, err
	}

	// Re-open sources settled by this dream run so they can be re-processed cleanly.
	if _, err := tx.Exec(ctx, `
		UPDATE memory_ingest_queue
		SET status = 'pending', dream_run_id = '', settled_at = NULL, leased_until = NULL
		WHERE org_id = $1 AND dream_run_id = $2 AND status = 'settled'
	`, orgID, dreamRunID); err != nil {
		return 0, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE memory_dream_runs
		SET status = 'rolled_back', finished_at = now()
		WHERE id = $1 AND org_id = $2
	`, dreamRunID, orgID); err != nil {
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
