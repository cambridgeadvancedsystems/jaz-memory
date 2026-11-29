# jaz-memory

Pure PostgreSQL Markdown-first agent memory engine for multi-tenant, 0-pod AI agents.

## Features

- **Markdown & path ergonomics**: `LONG_TERM`, `SHORT_TERM`, `daily/YYYY-MM-DD`, canonical wiki lanes (`people/`, `companies/`, `projects/`, `concepts/`, `notes/`, `tasks/`), `inbox/`, `sources/*`, and `dreams/*`, stored natively in PostgreSQL with TOAST LZ4 compression.
- **0 ms ACID single-page indexing**: Every write parses YAML frontmatter, `[[wikilinks]]`, structured `relations:`, aliases, and ~1,400-char chunks in Go and commits page, revision, search chunks, and graph edges in one transaction.
- **4-signal Reciprocal Rank Fusion (RRF) + `memory_grep`**: Combines weighted Unicode (`simple` + `english`) `tsvector`, exact/trigram title & alias match, temporal date-range / point-in-time filtering, and 1–2 hop bi-temporal graph expansion with canonical lane boosts, contradiction markers, and abstention signaling.
- **Bi-temporal graph & revision safety**: Non-destructive `valid_from` / `valid_until` edge invalidation, SHA-256 `expected_version` optimistic concurrency, atomic `memory_append_daily`, and 1-click single-page or whole-`dream` rollback.
- **Multi-scope ACLs & sleep-time consolidation**: Strict `(org_id, scope_type, scope_id)` scoping (`user | bot | space | org`), deterministic pre-`dream` noise filtering, `FOR UPDATE SKIP LOCKED` ingestion queue, and streaming `REPEATABLE READ` `.tar.zst` export/import.
- **7 0-pod MCP tools**: `memory_search`, `memory_grep`, `memory_get_page`, `memory_list`, `memory_write_page`, `memory_edit_page`, `memory_append_daily`.
