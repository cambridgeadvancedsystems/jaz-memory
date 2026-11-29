package pgstore

import (
	"context"
	"fmt"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/migrations"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

const (
	migrationLockName  = "jaz_memory_goose_migrations"
	migrationTableName = "goose_jaz_memory_version"
)

type Store struct {
	pool *pgxpool.Pool
}

type ScopeStats struct {
	Pages           int64 `json:"pages"`
	Chunks          int64 `json:"chunks"`
	NoiseChunks     int64 `json:"noise_chunks"`
	Aliases         int64 `json:"aliases"`
	LinksTotal      int64 `json:"links_total"`
	LinksExplicit   int64 `json:"links_explicit"`
	LinksTyped      int64 `json:"links_typed"`
	LinksMention    int64 `json:"links_mention"`
	UnresolvedLinks int64 `json:"unresolved_links"`
	TotalBodyBytes  int64 `json:"total_body_bytes"`
	DBBytes         int64 `json:"db_bytes"`
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) Pool() *pgxpool.Pool {
	return s.pool
}

func (s *Store) Close() {
	if s != nil && s.pool != nil {
		s.pool.Close()
	}
}

func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	lockConn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire memory migration lock conn: %w", err)
	}
	defer lockConn.Release()

	for {
		var acquired bool
		err := lockConn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext($1))`, migrationLockName).Scan(&acquired)
		if err != nil {
			return fmt.Errorf("acquire memory migration advisory lock: %w", err)
		}
		if acquired {
			break
		}
		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("acquire memory migration advisory lock: %w", ctx.Err())
		case <-timer.C:
		}
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = lockConn.Exec(unlockCtx, `SELECT pg_advisory_unlock(hashtext($1))`, migrationLockName)
	}()

	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()

	provider, err := goose.NewProvider(
		goose.DialectPostgres,
		db,
		migrations.FS,
		goose.WithTableName(migrationTableName),
	)
	if err != nil {
		return fmt.Errorf("init memory goose provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		return fmt.Errorf("apply memory migrations: %w", err)
	}
	return nil
}

func (s *Store) Stats(ctx context.Context, scope schema.Scope) (ScopeStats, error) {
	if !schema.ValidScope(scope) {
		return ScopeStats{}, schema.ErrInvalidScope
	}
	var st ScopeStats
	err := s.pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*) FROM memory_pages WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND deleted_at IS NULL),
			(SELECT COALESCE(SUM(OCTET_LENGTH(body_md)), 0) FROM memory_pages WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND deleted_at IS NULL),
			(SELECT COUNT(*) FROM memory_chunks WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3),
			(SELECT COUNT(*) FROM memory_chunks WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND is_noise),
			(SELECT COUNT(*) FROM memory_aliases WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3),
			(SELECT COUNT(*) FROM memory_links WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND valid_until IS NULL),
			(SELECT COUNT(*) FROM memory_links WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND valid_until IS NULL AND link_source = 'explicit'),
			(SELECT COUNT(*) FROM memory_links WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND valid_until IS NULL AND link_source IN ('relationship', 'frontmatter', 'dream')),
			(SELECT COUNT(*) FROM memory_links WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND valid_until IS NULL AND link_source = 'mention'),
			(SELECT COUNT(*) FROM memory_unresolved_links WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3),
			(SELECT
				pg_total_relation_size('memory_pages') +
				pg_total_relation_size('memory_page_revisions') +
				pg_total_relation_size('memory_chunks') +
				pg_total_relation_size('memory_aliases') +
				pg_total_relation_size('memory_links') +
				pg_total_relation_size('memory_unresolved_links') +
				pg_total_relation_size('memory_ingest_queue') +
				pg_total_relation_size('memory_dream_runs')
			)
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID).Scan(
		&st.Pages,
		&st.TotalBodyBytes,
		&st.Chunks,
		&st.NoiseChunks,
		&st.Aliases,
		&st.LinksTotal,
		&st.LinksExplicit,
		&st.LinksTyped,
		&st.LinksMention,
		&st.UnresolvedLinks,
		&st.DBBytes,
	)
	if err != nil {
		return ScopeStats{}, err
	}
	return st, nil
}
