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

type dreamRollbackTarget struct {
	pageID             int64
	slug               string
	firstRevID         int64
	parentVersion      string
	dreamVersion       string
	hasInterleavedEdit bool
}

// RollbackDreamRun atomically restores every unchanged page edited by dreamRunID
// back to its pre-dream parent_version (or soft-deletes unchanged pages newly
// created by that run), skips pages modified after or during the run as
// structured conflicts without overwriting or deleting them, cleans up
// dream-added edges and invalidations for reverted pages, re-opens settled
// sources, and marks the dream run rolled_back. Re-running on an already
// rolled-back dream run is a no-op returning AlreadyRolledBack=true.
func (s *Store) RollbackDreamRun(ctx context.Context, orgID, dreamRunID, actorUserID string) (schema.RollbackResult, error) {
	result := schema.RollbackResult{
		DreamRunID: dreamRunID,
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return schema.RollbackResult{}, err
	}
	defer tx.Rollback(ctx)

	var (
		scopeType  string
		scopeID    string
		status     string
		startedAt  time.Time
		finishedAt *time.Time
	)
	err = tx.QueryRow(ctx, `
		SELECT scope_type, scope_id, status, started_at, finished_at
		FROM memory_dream_runs
		WHERE id = $1 AND org_id = $2
		FOR UPDATE
	`, dreamRunID, orgID).Scan(&scopeType, &scopeID, &status, &startedAt, &finishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return schema.RollbackResult{}, schema.ErrNotFound
	}
	if err != nil {
		return schema.RollbackResult{}, err
	}
	if status == "running" {
		return schema.RollbackResult{}, schema.ErrDreamActive
	}
	if status == "rolled_back" {
		result.AlreadyRolledBack = true
		return result, nil
	}

	scope := schema.Scope{
		OrgID:     orgID,
		ScopeType: schema.ScopeType(scopeType),
		ScopeID:   scopeID,
	}
	targets, err := loadDreamRollbackTargetsTx(ctx, tx, scope, dreamRunID)
	if err != nil {
		return schema.RollbackResult{}, err
	}

	var revertedPageIDs []int64
	for _, t := range targets {
		conflict, err := s.rollbackDreamTargetTx(ctx, tx, scope, dreamRunID, actorUserID, t)
		if err != nil {
			return schema.RollbackResult{}, err
		}
		if conflict != nil {
			result.Conflicts = append(result.Conflicts, *conflict)
			continue
		}
		result.RevertedPages++
		revertedPageIDs = append(revertedPageIDs, t.pageID)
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
		return schema.RollbackResult{}, err
	}

	// Restore bi-temporal edges invalidated by pages that were actually reverted.
	if len(revertedPageIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE memory_links
			SET valid_until = NULL, invalidated_by_page_id = NULL
			WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
				AND invalidated_by_page_id = ANY($4)
		`, orgID, scopeType, scopeID, revertedPageIDs); err != nil {
			return schema.RollbackResult{}, err
		}
	}

	// Re-open sources settled by this dream run so they can be re-processed cleanly.
	if _, err := tx.Exec(ctx, `
		UPDATE memory_ingest_queue
		SET status = 'pending', dream_run_id = '', settled_at = NULL, leased_until = NULL
		WHERE org_id = $1 AND dream_run_id = $2 AND status = 'settled'
	`, orgID, dreamRunID); err != nil {
		return schema.RollbackResult{}, err
	}

	if _, err := tx.Exec(ctx, `
		UPDATE memory_dream_runs
		SET status = 'rolled_back', finished_at = COALESCE(finished_at, now())
		WHERE id = $1 AND org_id = $2
	`, dreamRunID, orgID); err != nil {
		return schema.RollbackResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return schema.RollbackResult{}, err
	}
	return result, nil
}

func loadDreamRollbackTargetsTx(ctx context.Context, tx pgx.Tx, scope schema.Scope, dreamRunID string) ([]dreamRollbackTarget, error) {
	rows, err := tx.Query(ctx, `
		WITH dream_revs AS (
			SELECT
				r.page_id,
				p.slug,
				r.id,
				r.version_sha,
				r.parent_version,
				ROW_NUMBER() OVER (PARTITION BY r.page_id ORDER BY r.id ASC) AS rn_first,
				ROW_NUMBER() OVER (PARTITION BY r.page_id ORDER BY r.id DESC) AS rn_last
			FROM memory_page_revisions r
			JOIN memory_pages p ON p.id = r.page_id
			WHERE r.org_id = $1 AND r.dream_run_id = $2
				AND p.org_id = $1 AND p.scope_type = $3 AND p.scope_id = $4
		),
		bounds AS (
			SELECT
				page_id,
				slug,
				MIN(id) AS first_rev_id,
				MAX(id) AS last_rev_id,
				MAX(parent_version) FILTER (WHERE rn_first = 1) AS parent_version,
				MAX(version_sha) FILTER (WHERE rn_last = 1) AS dream_version
			FROM dream_revs
			GROUP BY page_id, slug
		)
		SELECT
			b.page_id,
			b.slug,
			b.first_rev_id,
			b.parent_version,
			b.dream_version,
			EXISTS (
				SELECT 1
				FROM memory_page_revisions mid
				WHERE mid.page_id = b.page_id
					AND mid.id > b.first_rev_id
					AND mid.id < b.last_rev_id
					AND mid.dream_run_id <> $2
			) AS has_interleaved_edit
		FROM bounds b
		ORDER BY b.slug ASC
	`, scope.OrgID, dreamRunID, string(scope.ScopeType), scope.ScopeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var targets []dreamRollbackTarget
	for rows.Next() {
		var t dreamRollbackTarget
		if err := rows.Scan(
			&t.pageID,
			&t.slug,
			&t.firstRevID,
			&t.parentVersion,
			&t.dreamVersion,
			&t.hasInterleavedEdit,
		); err != nil {
			return nil, err
		}
		targets = append(targets, t)
	}
	return targets, rows.Err()
}

func (s *Store) rollbackDreamTargetTx(
	ctx context.Context,
	tx pgx.Tx,
	scope schema.Scope,
	dreamRunID string,
	actorUserID string,
	t dreamRollbackTarget,
) (*schema.RollbackConflict, error) {
	if err := lockPageSlugTx(ctx, tx, scope, t.slug); err != nil {
		return nil, err
	}
	cur, found, err := loadPageForUpdate(ctx, tx, scope, t.slug)
	if err != nil {
		return nil, err
	}
	if !found {
		return &schema.RollbackConflict{
			Path:            t.slug,
			ExpectedVersion: t.dreamVersion,
			Reason:          "page was deleted after dream run",
		}, nil
	}
	if cur.Version != t.dreamVersion {
		return &schema.RollbackConflict{
			Path:            t.slug,
			ExpectedVersion: t.dreamVersion,
			CurrentVersion:  cur.Version,
			Reason:          "page was modified after dream run",
		}, nil
	}
	if t.hasInterleavedEdit {
		return &schema.RollbackConflict{
			Path:            t.slug,
			ExpectedVersion: t.dreamVersion,
			CurrentVersion:  cur.Version,
			Reason:          "page was modified during dream run",
		}, nil
	}

	if t.parentVersion == "" {
		if err := softDeletePageTx(ctx, tx, t.pageID, t.dreamVersion); err != nil {
			return nil, err
		}
		return nil, nil
	}

	var prevBody string
	err = tx.QueryRow(ctx, `
		SELECT body_md FROM memory_page_revisions
		WHERE page_id = $1 AND version_sha = $2 AND id < $3
		ORDER BY id DESC
		LIMIT 1
	`, t.pageID, t.parentVersion, t.firstRevID).Scan(&prevBody)
	if errors.Is(err, pgx.ErrNoRows) {
		return &schema.RollbackConflict{
			Path:            t.slug,
			ExpectedVersion: t.dreamVersion,
			CurrentVersion:  cur.Version,
			Reason:          "pre-dream parent revision not found",
		}, nil
	}
	if err != nil {
		return nil, err
	}

	if _, err := s.writePageTx(ctx, tx, t.slug, schema.WriteRequest{
		Scope:           scope,
		Slug:            t.slug,
		Content:         prevBody,
		ExpectedVersion: t.dreamVersion,
		ChangeSource:    "revert",
		ActorUserID:     actorUserID,
		Summary:         "rollback dream run " + dreamRunID,
		AllowLongTerm:   true,
	}); err != nil {
		return nil, err
	}
	return nil, nil
}

func softDeletePageTx(ctx context.Context, tx pgx.Tx, pageID int64, expectedVersion string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE memory_pages
		SET deleted_at = now(), updated_at = now()
		WHERE id = $1 AND deleted_at IS NULL AND version_sha = $2
	`, pageID, expectedVersion)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("soft-delete page %d version %s: expected 1 row affected, got %d", pageID, expectedVersion, tag.RowsAffected())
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
	if _, err := tx.Exec(ctx, `DELETE FROM memory_unresolved_links WHERE from_page_id = $1`, pageID); err != nil {
		return err
	}
	return nil
}
