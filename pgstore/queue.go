package pgstore

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (s *Store) PendingIngestCount(ctx context.Context, scope schema.Scope) (int, error) {
	if !schema.ValidScope(scope) {
		return 0, schema.ErrInvalidScope
	}
	var count int
	err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM memory_ingest_queue
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
			AND (status = 'pending' OR (status = 'processing' AND leased_until < now()))
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID).Scan(&count)
	return count, err
}

// LeasePendingSources reserves up to limit pending (or expired-lease) source rows
// using FOR UPDATE SKIP LOCKED so concurrent workers never double-claim sources.
func (s *Store) LeasePendingSources(ctx context.Context, scope schema.Scope, dreamRunID string, limit int, leaseTTL time.Duration) ([]schema.IngestItem, error) {
	if !schema.ValidScope(scope) {
		return nil, schema.ErrInvalidScope
	}
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	if leaseTTL <= 0 {
		leaseTTL = 10 * time.Minute
	}
	leasedUntil := time.Now().UTC().Add(leaseTTL)

	rows, err := s.pool.Query(ctx, `
		WITH picked AS (
			SELECT id
			FROM memory_ingest_queue
			WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
				AND (status = 'pending' OR (status = 'processing' AND leased_until < now()))
			ORDER BY pending_at ASC, id ASC
			FOR UPDATE SKIP LOCKED
			LIMIT $4
		)
		UPDATE memory_ingest_queue q
		SET status = 'processing', dream_run_id = $5, leased_until = $6
		FROM picked
		WHERE q.id = picked.id
		RETURNING q.id, q.page_id, q.slug, q.provider, q.external_key,
			q.noise_score, q.noise_reason, q.status, q.dream_run_id,
			q.leased_until, q.pending_at, q.settled_at
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, limit, dreamRunID, leasedUntil)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []schema.IngestItem
	for rows.Next() {
		var item schema.IngestItem
		if err := rows.Scan(
			&item.ID, &item.PageID, &item.Slug, &item.Provider, &item.ExternalKey,
			&item.NoiseScore, &item.NoiseReason, &item.Status, &item.DreamRunID,
			&item.LeasedUntil, &item.PendingAt, &item.SettledAt,
		); err != nil {
			return nil, err
		}
		item.Scope = scope
		out = append(out, item)
	}
	return out, rows.Err()
}

// ExtendIngestLease pushes leased_until forward during long-running dream activities,
// eliminating stale-lease collisions between Temporal heartbeats and queue expiry.
func (s *Store) ExtendIngestLease(ctx context.Context, orgID, dreamRunID string, leaseTTL time.Duration) error {
	if leaseTTL <= 0 {
		leaseTTL = 10 * time.Minute
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE memory_ingest_queue
		SET leased_until = $3
		WHERE org_id = $1 AND dream_run_id = $2 AND status = 'processing'
	`, orgID, dreamRunID, time.Now().UTC().Add(leaseTTL))
	return err
}

func (s *Store) SettleSources(ctx context.Context, orgID, dreamRunID string, completedSlugs, releaseSlugs []string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if len(completedSlugs) > 0 {
		_, err = tx.Exec(ctx, `
			UPDATE memory_ingest_queue
			SET status = 'settled', settled_at = now(), leased_until = NULL
			WHERE org_id = $1 AND dream_run_id = $2 AND slug = ANY($3)
		`, orgID, dreamRunID, completedSlugs)
		if err != nil {
			return err
		}
	}
	if len(releaseSlugs) > 0 {
		_, err = tx.Exec(ctx, `
			UPDATE memory_ingest_queue
			SET status = 'pending', dream_run_id = '', leased_until = NULL
			WHERE org_id = $1 AND dream_run_id = $2 AND slug = ANY($3) AND status = 'processing'
		`, orgID, dreamRunID, releaseSlugs)
		if err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (s *Store) StartDreamRun(ctx context.Context, scope schema.Scope, triggerKind, model string) (schema.DreamRun, error) {
	if !schema.ValidScope(scope) {
		return schema.DreamRun{}, schema.ErrInvalidScope
	}
	if triggerKind == "" {
		triggerKind = "nightly"
	}
	runID := "drm_" + uuid.NewString()
	var run schema.DreamRun
	err := s.pool.QueryRow(ctx, `
		INSERT INTO memory_dream_runs (id, org_id, scope_type, scope_id, trigger_kind, status, model)
		VALUES ($1, $2, $3, $4, $5, 'running', $6)
		RETURNING id, trigger_kind, status, model, started_at
	`, runID, scope.OrgID, string(scope.ScopeType), scope.ScopeID, triggerKind, model).Scan(
		&run.ID, &run.TriggerKind, &run.Status, &run.Model, &run.StartedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return schema.DreamRun{}, schema.ErrDreamActive
		}
		return schema.DreamRun{}, err
	}
	run.Scope = scope
	return run, nil
}

func (s *Store) FinishDreamRun(ctx context.Context, orgID, runID, status, model string, sourcesProcessed, pagesChanged int, runSlug, reviewSlug string, warnings []string) error {
	if status == "" {
		status = "completed"
	}
	wJSON, err := json.Marshal(warnings)
	if err != nil {
		wJSON = []byte("[]")
	}
	_, err = s.pool.Exec(ctx, `
		UPDATE memory_dream_runs
		SET status = $3,
			model = CASE WHEN $4 <> '' THEN $4 ELSE model END,
			sources_processed = $5,
			pages_changed = $6,
			run_slug = $7,
			review_slug = $8,
			warnings_jsonb = $9,
			finished_at = now()
		WHERE id = $1 AND org_id = $2
	`, runID, orgID, status, strings.TrimSpace(model), sourcesProcessed, pagesChanged, runSlug, reviewSlug, wJSON)
	return err
}

func (s *Store) GetDreamRun(ctx context.Context, orgID, runID string) (schema.DreamRun, error) {
	var (
		r         schema.DreamRun
		scopeType string
		scopeID   string
		rawWarn   []byte
	)
	err := s.pool.QueryRow(ctx, `
		SELECT id, scope_type, scope_id, trigger_kind, status, model, sources_processed, pages_changed,
			run_slug, review_slug, warnings_jsonb, started_at, finished_at
		FROM memory_dream_runs
		WHERE id = $1 AND org_id = $2
	`, runID, orgID).Scan(
		&r.ID, &scopeType, &scopeID, &r.TriggerKind, &r.Status, &r.Model, &r.SourcesProcessed, &r.PagesChanged,
		&r.RunSlug, &r.ReviewSlug, &rawWarn, &r.StartedAt, &r.FinishedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return schema.DreamRun{}, schema.ErrNotFound
	}
	if err != nil {
		return schema.DreamRun{}, err
	}
	r.Scope = schema.Scope{OrgID: orgID, ScopeType: schema.ScopeType(scopeType), ScopeID: scopeID}
	_ = json.Unmarshal(rawWarn, &r.Warnings)
	return r, nil
}

func (s *Store) ListDreamRuns(ctx context.Context, scope schema.Scope, limit int) ([]schema.DreamRun, error) {
	if !schema.ValidScope(scope) {
		return nil, schema.ErrInvalidScope
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.pool.Query(ctx, `
		SELECT id, trigger_kind, status, model, sources_processed, pages_changed,
			run_slug, review_slug, warnings_jsonb, started_at, finished_at
		FROM memory_dream_runs
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
		ORDER BY started_at DESC
		LIMIT $4
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []schema.DreamRun
	for rows.Next() {
		var r schema.DreamRun
		var rawWarn []byte
		if err := rows.Scan(
			&r.ID, &r.TriggerKind, &r.Status, &r.Model, &r.SourcesProcessed, &r.PagesChanged,
			&r.RunSlug, &r.ReviewSlug, &rawWarn, &r.StartedAt, &r.FinishedAt,
		); err != nil {
			return nil, err
		}
		r.Scope = scope
		_ = json.Unmarshal(rawWarn, &r.Warnings)
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListScopesWithPendingSources returns scopes that currently have at least minPending
// non-noise sources queued (used by event-triggered micro-dream schedulers).
func (s *Store) ListScopesWithPendingSources(ctx context.Context, orgID string, minPending int) ([]schema.Scope, error) {
	if minPending <= 0 {
		minPending = 1
	}
	var (
		rows pgx.Rows
		err  error
	)
	if strings.TrimSpace(orgID) != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT org_id, scope_type, scope_id
			FROM memory_ingest_queue
			WHERE org_id = $1 AND (status = 'pending' OR (status = 'processing' AND leased_until < now()))
			GROUP BY org_id, scope_type, scope_id
			HAVING COUNT(*) >= $2
		`, orgID, minPending)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT org_id, scope_type, scope_id
			FROM memory_ingest_queue
			WHERE status = 'pending' OR (status = 'processing' AND leased_until < now())
			GROUP BY org_id, scope_type, scope_id
			HAVING COUNT(*) >= $1
		`, minPending)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []schema.Scope
	for rows.Next() {
		var sc schema.Scope
		var st string
		if err := rows.Scan(&sc.OrgID, &st, &sc.ScopeID); err != nil {
			return nil, err
		}
		sc.ScopeType = schema.ScopeType(st)
		out = append(out, sc)
	}
	return out, rows.Err()
}
