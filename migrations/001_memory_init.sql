-- +goose Up

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS memory_pages (
    id                 BIGSERIAL PRIMARY KEY,
    org_id             TEXT NOT NULL,
    scope_type         TEXT NOT NULL CHECK (scope_type IN ('user', 'bot', 'space', 'org')),
    scope_id           TEXT NOT NULL,
    slug               TEXT NOT NULL,
    lane               TEXT NOT NULL,
    title              TEXT NOT NULL DEFAULT '',
    aliases_jsonb      JSONB NOT NULL DEFAULT '[]',
    frontmatter_jsonb  JSONB NOT NULL DEFAULT '{}',
    body_md            TEXT NOT NULL DEFAULT '',
    body_chars         INT NOT NULL DEFAULT 0,
    version_sha        TEXT NOT NULL,
    extractor_version  INT NOT NULL DEFAULT 1,
    source_occurred_at TIMESTAMPTZ,
    superseded_by      TEXT NOT NULL DEFAULT '',
    deleted_at         TIMESTAMPTZ,
    updated_by         TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (org_id, scope_type, scope_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_mem_pages_scope_slug_prefix
    ON memory_pages (org_id, scope_type, scope_id, slug text_pattern_ops)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_mem_pages_scope_lane_occurred
    ON memory_pages (org_id, scope_type, scope_id, lane, COALESCE(source_occurred_at, updated_at) DESC)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_mem_pages_frontmatter_gin
    ON memory_pages USING GIN (frontmatter_jsonb jsonb_path_ops)
    WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS memory_page_revisions (
    id             BIGSERIAL PRIMARY KEY,
    page_id        BIGINT NOT NULL REFERENCES memory_pages(id) ON DELETE CASCADE,
    org_id         TEXT NOT NULL,
    version_sha    TEXT NOT NULL,
    parent_version TEXT NOT NULL DEFAULT '',
    body_md        TEXT NOT NULL,
    change_source  TEXT NOT NULL,
    dream_run_id   TEXT NOT NULL DEFAULT '',
    actor_user_id  TEXT NOT NULL DEFAULT '',
    summary        TEXT NOT NULL DEFAULT '',
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_mem_revs_page_recent
    ON memory_page_revisions (page_id, id DESC);

CREATE INDEX IF NOT EXISTS idx_mem_revs_dream_run
    ON memory_page_revisions (org_id, dream_run_id)
    WHERE dream_run_id <> '';

CREATE TABLE IF NOT EXISTS memory_chunks (
    page_id            BIGINT NOT NULL REFERENCES memory_pages(id) ON DELETE CASCADE,
    chunk_index        INT NOT NULL,
    org_id             TEXT NOT NULL,
    scope_type         TEXT NOT NULL,
    scope_id           TEXT NOT NULL,
    lane               TEXT NOT NULL,
    slug               TEXT NOT NULL,
    title              TEXT NOT NULL,
    body               TEXT NOT NULL,
    body_hash          TEXT NOT NULL,
    tsv                TSVECTOR NOT NULL,
    is_noise           BOOLEAN NOT NULL DEFAULT false,
    source_occurred_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (page_id, chunk_index)
);

CREATE INDEX IF NOT EXISTS idx_mem_chunks_tsv
    ON memory_chunks USING GIN (tsv)
    WHERE NOT is_noise;

CREATE INDEX IF NOT EXISTS idx_mem_chunks_trgm
    ON memory_chunks USING GIN (body gin_trgm_ops);

CREATE INDEX IF NOT EXISTS idx_mem_chunks_scope_time
    ON memory_chunks (org_id, scope_type, scope_id, source_occurred_at DESC)
    WHERE NOT is_noise;

CREATE INDEX IF NOT EXISTS idx_mem_chunks_scope_slug_prefix
    ON memory_chunks (org_id, scope_type, scope_id, slug text_pattern_ops);

CREATE TABLE IF NOT EXISTS memory_aliases (
    page_id          BIGINT NOT NULL REFERENCES memory_pages(id) ON DELETE CASCADE,
    org_id           TEXT NOT NULL,
    scope_type       TEXT NOT NULL,
    scope_id         TEXT NOT NULL,
    slug             TEXT NOT NULL,
    alias            TEXT NOT NULL,
    normalized_alias TEXT NOT NULL,
    PRIMARY KEY (page_id, normalized_alias)
);

CREATE INDEX IF NOT EXISTS idx_mem_aliases_norm
    ON memory_aliases (org_id, scope_type, scope_id, normalized_alias);

CREATE INDEX IF NOT EXISTS idx_mem_aliases_trgm
    ON memory_aliases USING GIN (normalized_alias gin_trgm_ops);

CREATE TABLE IF NOT EXISTS memory_links (
    id                     BIGSERIAL PRIMARY KEY,
    org_id                 TEXT NOT NULL,
    scope_type             TEXT NOT NULL,
    scope_id               TEXT NOT NULL,
    from_page_id           BIGINT NOT NULL REFERENCES memory_pages(id) ON DELETE CASCADE,
    from_slug              TEXT NOT NULL,
    to_slug                TEXT NOT NULL,
    link_type              TEXT NOT NULL,
    link_source            TEXT NOT NULL,
    epistemic_kind         TEXT NOT NULL DEFAULT 'fact' CHECK (epistemic_kind IN ('fact', 'decision', 'preference', 'open_loop', 'inference')),
    confidence             REAL NOT NULL DEFAULT 1.0,
    valid_from             TIMESTAMPTZ,
    valid_until            TIMESTAMPTZ,
    invalidated_by_page_id BIGINT REFERENCES memory_pages(id) ON DELETE SET NULL,
    ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    display                TEXT NOT NULL DEFAULT '',
    context                TEXT NOT NULL DEFAULT ''
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mem_links_unique_edge
    ON memory_links (from_page_id, to_slug, link_type, link_source, COALESCE(valid_from, '0001-01-01 00:00:00+00'::timestamptz));

CREATE INDEX IF NOT EXISTS idx_mem_links_incoming_active
    ON memory_links (org_id, scope_type, scope_id, to_slug, link_source)
    WHERE valid_until IS NULL;

CREATE INDEX IF NOT EXISTS idx_mem_links_outgoing_active
    ON memory_links (org_id, scope_type, scope_id, from_slug, link_source)
    WHERE valid_until IS NULL;

CREATE INDEX IF NOT EXISTS idx_mem_links_typed_active
    ON memory_links (org_id, scope_type, scope_id, link_type, from_slug, to_slug)
    WHERE link_source IN ('relationship', 'dream', 'frontmatter') AND valid_until IS NULL;

CREATE INDEX IF NOT EXISTS idx_mem_links_bitemporal
    ON memory_links (org_id, scope_type, scope_id, from_slug, valid_from, valid_until)
    WHERE valid_from IS NOT NULL OR valid_until IS NOT NULL;

CREATE TABLE IF NOT EXISTS memory_unresolved_links (
    from_page_id BIGINT NOT NULL REFERENCES memory_pages(id) ON DELETE CASCADE,
    org_id       TEXT NOT NULL,
    scope_type   TEXT NOT NULL,
    scope_id     TEXT NOT NULL,
    from_slug    TEXT NOT NULL,
    target_slug  TEXT NOT NULL,
    reason       TEXT NOT NULL,
    context      TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (from_page_id, target_slug)
);

CREATE INDEX IF NOT EXISTS idx_mem_unresolved_target
    ON memory_unresolved_links (org_id, scope_type, scope_id, target_slug);

CREATE TABLE IF NOT EXISTS memory_ingest_queue (
    id           BIGSERIAL PRIMARY KEY,
    org_id       TEXT NOT NULL,
    scope_type   TEXT NOT NULL,
    scope_id     TEXT NOT NULL,
    page_id      BIGINT NOT NULL REFERENCES memory_pages(id) ON DELETE CASCADE,
    slug         TEXT NOT NULL,
    provider     TEXT NOT NULL DEFAULT '',
    external_key TEXT NOT NULL DEFAULT '',
    noise_score  REAL NOT NULL DEFAULT 0,
    noise_reason TEXT NOT NULL DEFAULT '',
    status       TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'settled', 'filtered_noise')),
    dream_run_id TEXT NOT NULL DEFAULT '',
    leased_until TIMESTAMPTZ,
    pending_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    settled_at   TIMESTAMPTZ,
    UNIQUE (org_id, scope_type, scope_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_mem_ingest_pending
    ON memory_ingest_queue (org_id, scope_type, scope_id, status, pending_at)
    WHERE status IN ('pending', 'processing');

CREATE INDEX IF NOT EXISTS idx_mem_ingest_external_key
    ON memory_ingest_queue (org_id, scope_type, scope_id, provider, external_key)
    WHERE external_key <> '';

CREATE TABLE IF NOT EXISTS memory_dream_runs (
    id                TEXT PRIMARY KEY,
    org_id            TEXT NOT NULL,
    scope_type        TEXT NOT NULL,
    scope_id          TEXT NOT NULL,
    trigger_kind      TEXT NOT NULL DEFAULT 'nightly' CHECK (trigger_kind IN ('nightly', 'micro', 'manual')),
    status            TEXT NOT NULL CHECK (status IN ('running', 'completed', 'failed', 'rolled_back')),
    model             TEXT NOT NULL DEFAULT '',
    sources_processed INT NOT NULL DEFAULT 0,
    pages_changed     INT NOT NULL DEFAULT 0,
    run_slug          TEXT NOT NULL DEFAULT '',
    review_slug       TEXT NOT NULL DEFAULT '',
    warnings_jsonb    JSONB NOT NULL DEFAULT '[]',
    started_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_mem_dream_one_active
    ON memory_dream_runs (org_id, scope_type, scope_id)
    WHERE status = 'running';

-- +goose StatementBegin
DO $$
BEGIN
    ALTER TABLE memory_pages ALTER COLUMN body_md SET COMPRESSION lz4;
    ALTER TABLE memory_page_revisions ALTER COLUMN body_md SET COMPRESSION lz4;
    ALTER TABLE memory_chunks ALTER COLUMN body SET COMPRESSION lz4;
EXCEPTION WHEN feature_not_supported THEN
    NULL;
END $$;
-- +goose StatementEnd

-- +goose Down
DROP TABLE IF EXISTS memory_dream_runs;
DROP TABLE IF EXISTS memory_ingest_queue;
DROP TABLE IF EXISTS memory_unresolved_links;
DROP TABLE IF EXISTS memory_links;
DROP TABLE IF EXISTS memory_aliases;
DROP TABLE IF EXISTS memory_chunks;
DROP TABLE IF EXISTS memory_page_revisions;
DROP TABLE IF EXISTS memory_pages;
