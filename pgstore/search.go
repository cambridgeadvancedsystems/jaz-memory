package pgstore

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/cambridgeadvancedsystems/jaz-memory/markdown"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

type rawCandidate struct {
	scope            schema.Scope
	slug             string
	lane             string
	title            string
	snippet          string
	rank             int
	arm              string
	weight           float64
	epistemicKind    schema.EpistemicKind
	sourceOccurredAt *time.Time
	updatedAt        time.Time
	supersededBy     string
}

type relationalQuery struct {
	kind      string // fanout | between
	seed      string
	left      string
	right     string
	linkTypes []string
	direction string // in | out | both
}

type relationalPattern struct {
	re        *regexp.Regexp
	linkTypes []string
	direction string
}

var (
	betweenPatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)^\s*what\s+connects\s+(.+?)\s+and\s+(.+?)\s*\??\s*$`),
		regexp.MustCompile(`(?i)^\s*how\s+(?:is|are)\s+(.+?)\s+connected\s+to\s+(.+?)\s*\??\s*$`),
	}
	fanoutPatterns = []relationalPattern{
		{regexp.MustCompile(`(?i)^\s*who\s+(?:has\s+)?(?:invested|invests)\s+in\s+(.+?)\s*\??\s*$`), []string{"invested_in"}, "in"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:works|worked)\s+(?:at|for)\s+(.+?)\s*\??\s*$`), []string{"works_at"}, "in"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:is|was)\s+(?:the\s+)?(?:director|head|ceo|cto)\s+of\s+(.+?)\s*\??\s*$`), []string{"works_at"}, "in"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:founded|started|co-founded|cofounded)\s+(.+?)\s*\??\s*$`), []string{"founder_of"}, "in"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:advises|advised|is\s+(?:an\s+)?advisor\s+to)\s+(.+?)\s*\??\s*$`), []string{"advises"}, "in"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:owns|maintains)\s+(.+?)\s*\??\s*$`), []string{"owns"}, "in"},
		{regexp.MustCompile(`(?i)^\s*what\s+blocks\s+(.+?)\s*\??\s*$`), []string{"blocks"}, "in"},
		{regexp.MustCompile(`(?i)^\s*where\s+(?:does|did)\s+(.+?)\s+(?:work|works|worked)\s*\??\s*$`), []string{"works_at"}, "out"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:are|is)\s+(.+?)'?s\s+friends\s*\??\s*$`), []string{"friend"}, "both"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:is|are)\s+friends\s+with\s+(.+?)\s*\??\s*$`), []string{"friend"}, "both"},
		{regexp.MustCompile(`(?i)^\s*who\s+(?:works|worked)\s+with\s+(.+?)\s*\??\s*$`), []string{"works_with"}, "both"},
	}
	stopWords = map[string]bool{
		"a": true, "an": true, "and": true, "are": true, "at": true, "did": true,
		"do": true, "does": true, "for": true, "from": true, "how": true, "in": true,
		"is": true, "me": true, "my": true, "of": true, "on": true, "or": true,
		"tell": true, "the": true, "to": true, "was": true, "what": true, "when": true,
		"where": true, "which": true, "who": true, "why": true, "with": true, "about": true,
	}
)

// Search executes 4-signal parallel Reciprocal Rank Fusion (RRF) retrieval:
// (1) weighted Unicode lexical tsvector + trigram fallback,
// (2) title/alias exact & trigram lookup,
// (3) temporal window / point-in-time filtering,
// (4) bi-temporal relational + 1-2 hop graph expansion.
func (s *Store) Search(ctx context.Context, opts schema.SearchOptions) (schema.SearchResponse, error) {
	start := time.Now()
	query := strings.TrimSpace(opts.Query)
	if query == "" || len(opts.Scopes) == 0 {
		return schema.SearchResponse{
			Query:            query,
			EvidenceStrength: schema.EvidenceNone,
			Abstain:          true,
		}, nil
	}
	for _, sc := range opts.Scopes {
		if !schema.ValidScope(sc) {
			return schema.SearchResponse{}, schema.ErrInvalidScope
		}
	}
	limit := opts.Limit
	if limit <= 0 || limit > 50 {
		limit = 10
	}
	poolLimit := min(max(limit*4, 20), 100)

	var all []rawCandidate

	// Arm A: Relational bi-temporal query (fanout / between).
	relHits, err := s.searchRelational(ctx, opts, poolLimit)
	if err != nil {
		return schema.SearchResponse{}, err
	}
	all = append(all, relHits...)

	// Arm B: Title / alias exact + trigram match.
	aliasHits, err := s.searchTitleAlias(ctx, opts, poolLimit)
	if err != nil {
		return schema.SearchResponse{}, err
	}
	all = append(all, aliasHits...)

	// Arm C: Weighted Unicode full-text + temporal filter + trigram fallback.
	lexHits, err := s.searchLexical(ctx, opts, poolLimit)
	if err != nil {
		return schema.SearchResponse{}, err
	}
	all = append(all, lexHits...)

	// Arm D: 1-hop (and optional deep 2-hop) bi-temporal graph expansion from top seeds.
	fused := fuseRRF(all, time.Now().UTC())
	seedCount := min(len(fused), limit)
	graphHitsCount := 0
	if seedCount > 0 {
		seeds := make([]seedKey, 0, seedCount)
		seen := make(map[string]bool, len(fused))
		for _, h := range fused {
			key := h.Scope.Label() + "\x00" + h.Slug
			seen[key] = true
			if len(seeds) < seedCount {
				seeds = append(seeds, seedKey{scope: h.Scope, slug: h.Slug})
			}
		}
		hop1, err := s.expandGraph(ctx, seeds, opts.PointInTime, limit, 0.80)
		if err != nil {
			return schema.SearchResponse{}, err
		}
		var hop2Seeds []seedKey
		for _, c := range hop1 {
			key := c.scope.Label() + "\x00" + c.slug
			if !seen[key] {
				seen[key] = true
				graphHitsCount++
				hop2Seeds = append(hop2Seeds, seedKey{scope: c.scope, slug: c.slug})
			}
		}
		all = append(all, hop1...)
		if opts.Deep && len(hop2Seeds) > 0 {
			hop2, err := s.expandGraph(ctx, hop2Seeds, opts.PointInTime, limit, 0.45)
			if err != nil {
				return schema.SearchResponse{}, err
			}
			for _, c := range hop2 {
				key := c.scope.Label() + "\x00" + c.slug
				if !seen[key] {
					seen[key] = true
					graphHitsCount++
				}
			}
			all = append(all, hop2...)
		}
		fused = fuseRRF(all, time.Now().UTC())
	}

	if len(fused) > limit {
		fused = fused[:limit]
	}

	// Mark open contradictions on returned pages in one batch query.
	if err := s.attachContradictions(ctx, fused); err != nil {
		return schema.SearchResponse{}, err
	}

	strength, abstain := classifyEvidence(fused, query)
	return schema.SearchResponse{
		Query:            query,
		EvidenceStrength: strength,
		Abstain:          abstain,
		Hits:             fused,
		GraphHits:        graphHitsCount,
		DurationMs:       time.Since(start).Milliseconds(),
	}, nil
}

func (s *Store) searchLexical(ctx context.Context, opts schema.SearchOptions, limit int) ([]rawCandidate, error) {
	scopeClause, args := buildScopeFilter("c", opts.Scopes, 1)
	conds := []string{scopeClause}
	if !opts.IncludeNoise {
		conds = append(conds, "NOT c.is_noise")
	}
	if opts.After != nil {
		args = append(args, opts.After.UTC())
		conds = append(conds, fmt.Sprintf("c.source_occurred_at >= $%d", len(args)))
	}
	if opts.Before != nil {
		args = append(args, opts.Before.UTC())
		conds = append(conds, fmt.Sprintf("c.source_occurred_at <= $%d", len(args)))
	}
	if opts.PointInTime != nil {
		args = append(args, opts.PointInTime.UTC())
		conds = append(conds, fmt.Sprintf("c.source_occurred_at <= $%d", len(args)))
	}

	// Try AND-semantics websearch first, then OR-semantics over significant tokens,
	// then trigram similarity fallback for CJK / short code tokens / punctuation.
	argsAll := append(slices.Clone(args), opts.Query, limit)
	qIdx := len(args) + 1

	runTSQ := func(tsqExpr string, qArgs []any, qParam int) ([]rawCandidate, error) {
		sql := fmt.Sprintf(`
			WITH q AS (SELECT %s AS tsq)
			SELECT DISTINCT ON (c.org_id, c.scope_type, c.scope_id, c.slug)
				c.org_id, c.scope_type, c.scope_id, c.slug, c.lane, c.title,
				LEFT(c.body, 600) AS snippet,
				ts_rank_cd(c.tsv, q.tsq, 32) AS score,
				p.source_occurred_at, p.updated_at, p.superseded_by
			FROM memory_chunks c
			JOIN memory_pages p ON p.id = c.page_id AND p.deleted_at IS NULL
			CROSS JOIN q
			WHERE %s AND q.tsq <> ''::tsquery AND c.tsv @@ q.tsq
			ORDER BY c.org_id, c.scope_type, c.scope_id, c.slug, score DESC
		`, tsqExpr, strings.Join(conds, " AND "))

		wrapped := fmt.Sprintf(`
			SELECT org_id, scope_type, scope_id, slug, lane, title, snippet, score, source_occurred_at, updated_at, superseded_by
			FROM (%s) best
			ORDER BY score DESC, slug ASC
			LIMIT $%d
		`, sql, qParam+1)
		rows, err := s.pool.Query(ctx, wrapped, qArgs...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanCandidates(rows, "lexical", 1.2)
	}

	tsqAll := fmt.Sprintf("(websearch_to_tsquery('simple', $%d) || websearch_to_tsquery('english', $%d))", qIdx, qIdx)
	hits, err := runTSQ(tsqAll, argsAll, qIdx)
	if err != nil {
		return nil, err
	}
	if len(hits) > 0 {
		return hits, nil
	}

	tokens := unicodeTokens(opts.Query)
	if len(tokens) > 1 {
		orQuery := strings.Join(tokens, " OR ")
		argsOr := append(slices.Clone(args), orQuery, limit)
		tsqOr := fmt.Sprintf("(websearch_to_tsquery('simple', $%d) || websearch_to_tsquery('english', $%d))", qIdx, qIdx)
		orHits, err := runTSQ(tsqOr, argsOr, qIdx)
		if err != nil {
			return nil, err
		}
		hits = append(hits, orHits...)
		if len(hits) > 0 {
			return hits, nil
		}
	}

	// Trigram fallback handles non-space-delimited Unicode (e.g. CJK), invoice codes, and typos.
	// Query memory_chunks.body directly so PostgreSQL uses idx_mem_chunks_trgm (GIN gin_trgm_ops).
	trgmArgs := append(slices.Clone(args), opts.Query, "%"+opts.Query+"%", limit)
	trgmSQL := fmt.Sprintf(`
		SELECT org_id, scope_type, scope_id, slug, lane, title, snippet, score, source_occurred_at, updated_at, superseded_by
		FROM (
			SELECT DISTINCT ON (c.org_id, c.scope_type, c.scope_id, c.slug)
				c.org_id, c.scope_type, c.scope_id, c.slug, c.lane, c.title,
				LEFT(c.body, 600) AS snippet,
				similarity(c.body, $%d) AS score,
				p.source_occurred_at, p.updated_at, p.superseded_by
			FROM memory_chunks c
			JOIN memory_pages p ON p.id = c.page_id AND p.deleted_at IS NULL
			WHERE %s AND c.body ILIKE $%d
			ORDER BY c.org_id, c.scope_type, c.scope_id, c.slug, score DESC
		) best
		ORDER BY score DESC, slug ASC
		LIMIT $%d
	`, qIdx, strings.Join(conds, " AND "), qIdx+1, qIdx+2)
	rows, err := s.pool.Query(ctx, trgmSQL, trgmArgs...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	trgmHits, err := scanCandidates(rows, "trigram", 0.9)
	if err != nil {
		return nil, err
	}
	return append(hits, trgmHits...), nil
}

func (s *Store) searchTitleAlias(ctx context.Context, opts schema.SearchOptions, limit int) ([]rawCandidate, error) {
	terms := aliasSearchTerms(opts.Query)
	if len(terms) == 0 {
		return nil, nil
	}
	normFull := markdown.NormalizeAlias(opts.Query)
	scopeClause, args := buildScopeFilter("a", opts.Scopes, 1)
	args = append(args, terms, normFull, limit)
	termsIdx := len(args) - 2
	fullIdx := len(args) - 1
	limIdx := len(args)

	// Fast B-tree exact / phrase-term lookup on idx_mem_aliases_norm.
	exactSQL := fmt.Sprintf(`
		SELECT org_id, scope_type, scope_id, slug, lane, title, snippet, score, source_occurred_at, updated_at, superseded_by
		FROM (
			SELECT DISTINCT ON (p.org_id, p.scope_type, p.scope_id, p.slug)
				p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title,
				COALESCE(LEFT(c.body, 600), p.title) AS snippet,
				MAX(
					CASE
						WHEN a.normalized_alias = $%d THEN 2.0
						ELSE 1.5
					END
				) AS score,
				p.source_occurred_at, p.updated_at, p.superseded_by
			FROM memory_aliases a
			JOIN memory_pages p ON p.id = a.page_id AND p.deleted_at IS NULL
			LEFT JOIN memory_chunks c ON c.page_id = p.id AND c.chunk_index = 0
			WHERE %s AND (a.normalized_alias = $%d OR a.normalized_alias = ANY($%d))
			GROUP BY p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title, c.body, p.source_occurred_at, p.updated_at, p.superseded_by
		) ranked
		ORDER BY score DESC, slug ASC
		LIMIT $%d
	`, fullIdx, scopeClause, fullIdx, termsIdx, limIdx)

	rows, err := s.pool.Query(ctx, exactSQL, args...)
	if err != nil {
		return nil, err
	}
	hits, err := scanCandidates(rows, "alias", 1.35)
	rows.Close()
	if err != nil {
		return nil, err
	}
	if len(hits) >= 3 || len(normFull) > 48 || len(strings.Fields(normFull)) > 4 {
		return hits, nil
	}

	// Fuzzy trigram alias lookup only for short entity-like queries when exact match is sparse.
	trgmScope, trgmArgs := buildScopeFilter("a", opts.Scopes, 1)
	trgmArgs = append(trgmArgs, normFull, limit)
	fIdx := len(trgmArgs) - 1
	lIdx := len(trgmArgs)
	trgmSQL := fmt.Sprintf(`
		SELECT org_id, scope_type, scope_id, slug, lane, title, snippet, score, source_occurred_at, updated_at, superseded_by
		FROM (
			SELECT DISTINCT ON (p.org_id, p.scope_type, p.scope_id, p.slug)
				p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title,
				COALESCE(LEFT(c.body, 600), p.title) AS snippet,
				MAX(similarity(a.normalized_alias, $%d)) AS score,
				p.source_occurred_at, p.updated_at, p.superseded_by
			FROM memory_aliases a
			JOIN memory_pages p ON p.id = a.page_id AND p.deleted_at IS NULL
			LEFT JOIN memory_chunks c ON c.page_id = p.id AND c.chunk_index = 0
			WHERE %s AND a.normalized_alias %% $%d
			GROUP BY p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title, c.body, p.source_occurred_at, p.updated_at, p.superseded_by
		) ranked
		ORDER BY score DESC, slug ASC
		LIMIT $%d
	`, fIdx, trgmScope, fIdx, lIdx)
	tRows, err := s.pool.Query(ctx, trgmSQL, trgmArgs...)
	if err != nil {
		return nil, err
	}
	trgmHits, err := scanCandidates(tRows, "alias", 1.1)
	tRows.Close()
	if err != nil {
		return nil, err
	}
	return append(hits, trgmHits...), nil
}

func (s *Store) searchRelational(ctx context.Context, opts schema.SearchOptions, limit int) ([]rawCandidate, error) {
	rq := parseRelationalQuery(opts.Query)
	if rq.kind == "" {
		return nil, nil
	}
	temporalFilter, tArgs := buildTemporalEdgeFilter("l", opts.PointInTime, 1)
	if rq.kind == "fanout" {
		seedScope, seedSlug, err := s.resolveEntity(ctx, opts.Scopes, rq.seed)
		if err != nil || seedSlug == "" {
			return nil, err
		}
		args := append([]any{seedScope.OrgID, string(seedScope.ScopeType), seedScope.ScopeID, rq.linkTypes, seedSlug}, tArgs...)
		// Re-index temporal parameter if present.
		tClause := "l.valid_until IS NULL"
		if opts.PointInTime != nil {
			tClause = fmt.Sprintf("(l.valid_from IS NULL OR l.valid_from <= $%d) AND (l.valid_until IS NULL OR l.valid_until > $%d)", len(args), len(args))
		}
		_ = temporalFilter
		args = append(args, limit)
		limIdx := len(args)

		var edgeSQL string
		switch rq.direction {
		case "out":
			edgeSQL = fmt.Sprintf(`
				SELECT l.to_slug AS target_slug, l.link_type, l.context, l.epistemic_kind
				FROM memory_links l
				WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3
					AND l.link_source IN ('relationship', 'frontmatter', 'dream')
					AND l.link_type = ANY($4) AND l.from_slug = $5 AND %s
			`, tClause)
		case "both":
			edgeSQL = fmt.Sprintf(`
				SELECT l.to_slug AS target_slug, l.link_type, l.context, l.epistemic_kind
				FROM memory_links l
				WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3
					AND l.link_source IN ('relationship', 'frontmatter', 'dream')
					AND l.link_type = ANY($4) AND l.from_slug = $5 AND %s
				UNION ALL
				SELECT l.from_slug AS target_slug, l.link_type, l.context, l.epistemic_kind
				FROM memory_links l
				WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3
					AND l.link_source IN ('relationship', 'frontmatter', 'dream')
					AND l.link_type = ANY($4) AND l.to_slug = $5 AND %s
			`, tClause, tClause)
		default:
			edgeSQL = fmt.Sprintf(`
				SELECT l.from_slug AS target_slug, l.link_type, l.context, l.epistemic_kind
				FROM memory_links l
				WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3
					AND l.link_source IN ('relationship', 'frontmatter', 'dream')
					AND l.link_type = ANY($4) AND l.to_slug = $5 AND %s
			`, tClause)
		}

		query := fmt.Sprintf(`
			WITH edges AS (%s)
			SELECT DISTINCT ON (p.slug)
				p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title,
				CASE WHEN e.context <> '' THEN '[' || e.link_type || '] ' || e.context ELSE COALESCE(LEFT(c.body, 600), p.title) END AS snippet,
				1.0::float8 AS score,
				p.source_occurred_at, p.updated_at, p.superseded_by
			FROM edges e
			JOIN memory_pages p ON p.org_id = $1 AND p.scope_type = $2 AND p.scope_id = $3 AND p.slug = e.target_slug AND p.deleted_at IS NULL
			LEFT JOIN memory_chunks c ON c.page_id = p.id AND c.chunk_index = 0
			LIMIT $%d
		`, edgeSQL, limIdx)
		rows, err := s.pool.Query(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		return scanCandidates(rows, "relationship", 3.5)
	}

	// "what connects A and B"
	leftScope, leftSlug, err := s.resolveEntity(ctx, opts.Scopes, rq.left)
	if err != nil || leftSlug == "" {
		return nil, err
	}
	_, rightSlug, err := s.resolveEntity(ctx, []schema.Scope{leftScope}, rq.right)
	if err != nil || rightSlug == "" || leftSlug == rightSlug {
		return nil, err
	}
	args := []any{leftScope.OrgID, string(leftScope.ScopeType), leftScope.ScopeID, leftSlug, rightSlug}
	tClause := "l.valid_until IS NULL"
	if opts.PointInTime != nil {
		args = append(args, opts.PointInTime.UTC())
		tClause = fmt.Sprintf("(l.valid_from IS NULL OR l.valid_from <= $%d) AND (l.valid_until IS NULL OR l.valid_until > $%d)", len(args), len(args))
	}
	args = append(args, limit)
	limIdx := len(args)

	query := fmt.Sprintf(`
		WITH undirected AS (
			SELECT l.from_slug AS a, l.to_slug AS b, l.link_type, l.context
			FROM memory_links l
			WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3
				AND l.link_source IN ('relationship', 'frontmatter', 'dream', 'explicit') AND %s
			UNION ALL
			SELECT l.to_slug AS a, l.from_slug AS b, l.link_type, l.context
			FROM memory_links l
			WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3
				AND l.link_source IN ('relationship', 'frontmatter', 'dream', 'explicit') AND %s
		),
		candidates AS (
			SELECT $4::text AS slug, 2.0::float8 AS score, '[' || link_type || '] ' || context AS snippet
			FROM undirected WHERE a = $4 AND b = $5
			UNION ALL
			SELECT $5::text AS slug, 2.0::float8 AS score, '[' || link_type || '] ' || context AS snippet
			FROM undirected WHERE a = $5 AND b = $4
			UNION ALL
			SELECT u1.b AS slug, 1.5::float8 AS score,
				'[' || u1.link_type || '+' || u2.link_type || '] ' || u1.context || ' / ' || u2.context AS snippet
			FROM undirected u1
			JOIN undirected u2 ON u2.b = u1.b
			WHERE u1.a = $4 AND u2.a = $5 AND u1.b NOT IN ($4, $5)
		)
		SELECT DISTINCT ON (p.slug)
			p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title,
			cnd.snippet, cnd.score, p.source_occurred_at, p.updated_at, p.superseded_by
		FROM candidates cnd
		JOIN memory_pages p ON p.org_id = $1 AND p.scope_type = $2 AND p.scope_id = $3 AND p.slug = cnd.slug AND p.deleted_at IS NULL
		ORDER BY p.slug, cnd.score DESC
		LIMIT $%d
	`, tClause, tClause, limIdx)
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanCandidates(rows, "relationship", 2.2)
}

type seedKey struct {
	scope schema.Scope
	slug  string
}

func (s *Store) expandGraph(ctx context.Context, seeds []seedKey, pointInTime *time.Time, limit int, weight float64) ([]rawCandidate, error) {
	if len(seeds) == 0 {
		return nil, nil
	}
	// Group seeds by scope so graph traversal never crosses ACL boundaries.
	byScope := map[schema.Scope][]string{}
	for _, sd := range seeds {
		byScope[sd.scope] = append(byScope[sd.scope], sd.slug)
	}
	var out []rawCandidate
	for sc, slugs := range byScope {
		args := []any{sc.OrgID, string(sc.ScopeType), sc.ScopeID, slugs}
		tClause := "l.valid_until IS NULL"
		if pointInTime != nil {
			args = append(args, pointInTime.UTC())
			tClause = fmt.Sprintf("(l.valid_from IS NULL OR l.valid_from <= $%d) AND (l.valid_until IS NULL OR l.valid_until > $%d)", len(args), len(args))
		}
		args = append(args, limit)
		limIdx := len(args)

		query := fmt.Sprintf(`
			WITH edges AS (
				SELECT l.to_slug AS slug,
					CASE l.link_source WHEN 'relationship' THEN 1.5 WHEN 'frontmatter' THEN 1.3 WHEN 'explicit' THEN 1.0 ELSE 0.6 END AS w
				FROM memory_links l
				WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3 AND l.from_slug = ANY($4) AND %s
				UNION ALL
				SELECT l.from_slug AS slug,
					CASE l.link_source WHEN 'relationship' THEN 1.4 WHEN 'frontmatter' THEN 1.2 WHEN 'explicit' THEN 0.9 ELSE 0.5 END AS w
				FROM memory_links l
				WHERE l.org_id = $1 AND l.scope_type = $2 AND l.scope_id = $3 AND l.to_slug = ANY($4) AND %s
			),
			ranked AS (
				SELECT slug, MAX(w) AS score
				FROM edges
				WHERE NOT (slug = ANY($4)) AND slug NOT LIKE 'dreams/%%'
				GROUP BY slug
				ORDER BY score DESC, slug ASC
				LIMIT $%d
			)
			SELECT p.org_id, p.scope_type, p.scope_id, p.slug, p.lane, p.title,
				COALESCE(LEFT(c.body, 600), p.title) AS snippet,
				r.score::float8,
				p.source_occurred_at, p.updated_at, p.superseded_by
			FROM ranked r
			JOIN memory_pages p ON p.org_id = $1 AND p.scope_type = $2 AND p.scope_id = $3 AND p.slug = r.slug AND p.deleted_at IS NULL
			LEFT JOIN memory_chunks c ON c.page_id = p.id AND c.chunk_index = 0
			ORDER BY r.score DESC, p.slug ASC
		`, tClause, tClause, limIdx)
		rows, err := s.pool.Query(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		cands, err := scanCandidates(rows, "graph", weight)
		rows.Close()
		if err != nil {
			return nil, err
		}
		out = append(out, cands...)
	}
	return out, nil
}

func (s *Store) resolveEntity(ctx context.Context, scopes []schema.Scope, text string) (schema.Scope, string, error) {
	cleaned := cleanEntityPhrase(text)
	if cleaned == "" {
		return schema.Scope{}, "", nil
	}
	norm := markdown.NormalizeAlias(cleaned)
	scopeClause, args := buildScopeFilter("a", scopes, 1)
	args = append(args, norm)
	normIdx := len(args)

	rows, err := s.pool.Query(ctx, fmt.Sprintf(`
		SELECT a.org_id, a.scope_type, a.scope_id, a.slug,
			CASE WHEN a.normalized_alias = $%d THEN 2.0 ELSE similarity(a.normalized_alias, $%d) END AS sim
		FROM memory_aliases a
		JOIN memory_pages p ON p.id = a.page_id AND p.deleted_at IS NULL
		WHERE %s AND (a.normalized_alias = $%d OR a.normalized_alias %% $%d)
		ORDER BY sim DESC, a.slug ASC
		LIMIT 1
	`, normIdx, normIdx, scopeClause, normIdx, normIdx), args...)
	if err != nil {
		return schema.Scope{}, "", err
	}
	defer rows.Close()
	if rows.Next() {
		var sc schema.Scope
		var st, slug string
		var sim float64
		if err := rows.Scan(&sc.OrgID, &st, &sc.ScopeID, &slug, &sim); err != nil {
			return schema.Scope{}, "", err
		}
		sc.ScopeType = schema.ScopeType(st)
		return sc, slug, nil
	}
	return schema.Scope{}, "", rows.Err()
}

func (s *Store) attachContradictions(ctx context.Context, hits []schema.SearchHit) error {
	if len(hits) == 0 {
		return nil
	}
	byScope := map[schema.Scope][]int{}
	for i := range hits {
		byScope[hits[i].Scope] = append(byScope[hits[i].Scope], i)
	}
	for sc, idxs := range byScope {
		slugs := make([]string, 0, len(idxs))
		for _, i := range idxs {
			slugs = append(slugs, hits[i].Slug)
		}
		rows, err := s.pool.Query(ctx, `
			SELECT from_slug, to_slug
			FROM memory_links
			WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3
				AND link_type = 'contradicts' AND valid_until IS NULL
				AND (from_slug = ANY($4) OR to_slug = ANY($4))
		`, sc.OrgID, string(sc.ScopeType), sc.ScopeID, slugs)
		if err != nil {
			return err
		}
		flagged := map[string]bool{}
		for rows.Next() {
			var a, b string
			if err := rows.Scan(&a, &b); err != nil {
				rows.Close()
				return err
			}
			flagged[a] = true
			flagged[b] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, i := range idxs {
			if flagged[hits[i].Slug] {
				hits[i].HasContradiction = true
			}
		}
	}
	return nil
}

// Grep provides fast 0-pod literal/regex search across scoped pages using pg_trgm
// GIN indexes + text_pattern_ops slug prefixes, returning file paths and line numbers.
func (s *Store) Grep(ctx context.Context, opts schema.GrepOptions) ([]schema.GrepMatch, error) {
	pattern := strings.TrimSpace(opts.Pattern)
	if pattern == "" || len(opts.Scopes) == 0 {
		return nil, nil
	}
	re, err := regexp.Compile("(?i)" + pattern)
	if err != nil {
		return nil, fmt.Errorf("invalid grep pattern: %w", err)
	}
	limit := opts.Limit
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	scopeClause, args := buildScopeFilter("c", opts.Scopes, 1)
	conds := []string{scopeClause}
	if !opts.IncludeNoise {
		conds = append(conds, "NOT c.is_noise")
	}
	if prefix := strings.TrimSpace(opts.Prefix); prefix != "" {
		clean := strings.ToLower(strings.Trim(strings.ReplaceAll(prefix, "\\", "/"), "/"))
		args = append(args, clean+"%")
		conds = append(conds, fmt.Sprintf("c.slug LIKE $%d", len(args)))
	}
	args = append(args, pattern, limit*4, limit)
	patIdx := len(args) - 2
	candIdx := len(args) - 1
	limIdx := len(args)

	query := fmt.Sprintf(`
		WITH matched AS (
			SELECT DISTINCT c.page_id
			FROM memory_chunks c
			WHERE %s AND c.body ~* $%d
			LIMIT $%d
		)
		SELECT p.org_id, p.scope_type, p.scope_id, p.slug, p.title, p.body_md
		FROM matched m
		JOIN memory_pages p ON p.id = m.page_id AND p.deleted_at IS NULL
		ORDER BY p.updated_at DESC, p.slug ASC
		LIMIT $%d
	`, strings.Join(conds, " AND "), patIdx, candIdx, limIdx)

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []schema.GrepMatch
	for rows.Next() {
		var sc schema.Scope
		var st, slug, title, bodyMD string
		if err := rows.Scan(&sc.OrgID, &st, &sc.ScopeID, &slug, &title, &bodyMD); err != nil {
			return nil, err
		}
		sc.ScopeType = schema.ScopeType(st)
		var lines []schema.GrepLine
		for i, line := range strings.Split(bodyMD, "\n") {
			if re.MatchString(line) {
				trimmed := strings.TrimRight(line, "\r")
				if len(trimmed) > 300 {
					trimmed = trimmed[:300] + "..."
				}
				lines = append(lines, schema.GrepLine{LineNumber: i + 1, Text: trimmed})
				if len(lines) >= 12 {
					break
				}
			}
		}
		if len(lines) > 0 {
			out = append(out, schema.GrepMatch{Scope: sc, Slug: slug, Title: title, Lines: lines})
		}
	}
	return out, rows.Err()
}

func fuseRRF(candidates []rawCandidate, now time.Time) []schema.SearchHit {
	const rrfK = 60.0
	type acc struct {
		hit      schema.SearchHit
		vias     map[string]bool
		armBest  map[string]float64
	}
	byKey := map[string]*acc{}
	for _, c := range candidates {
		key := c.scope.Label() + "\x00" + c.slug
		entry, ok := byKey[key]
		if !ok {
			staleDays := 0
			refTime := c.updatedAt
			if c.sourceOccurredAt != nil {
				refTime = *c.sourceOccurredAt
			}
			if !refTime.IsZero() && now.After(refTime) {
				staleDays = int(now.Sub(refTime).Hours() / 24)
			}
			entry = &acc{
				hit: schema.SearchHit{
					Scope:            c.scope,
					Slug:             c.slug,
					Lane:             c.lane,
					Title:            c.title,
					Snippet:          c.snippet,
					EpistemicKind:    c.epistemicKind,
					SourceOccurredAt: c.sourceOccurredAt,
					UpdatedAt:        c.updatedAt,
					StaleDays:        staleDays,
					SupersededBy:     c.supersededBy,
				},
				vias:    map[string]bool{},
				armBest: map[string]float64{},
			}
			byKey[key] = entry
		}
		contrib := c.weight / (rrfK + float64(c.rank))
		if contrib > entry.armBest[c.arm] {
			entry.armBest[c.arm] = contrib
		}
		entry.vias[c.arm] = true
		if entry.hit.Snippet == "" && c.snippet != "" {
			entry.hit.Snippet = c.snippet
		}
	}

	out := make([]schema.SearchHit, 0, len(byKey))
	for _, entry := range byKey {
		var rrfSum float64
		for _, contrib := range entry.armBest {
			rrfSum += contrib
		}
		boost := laneAuthorityBoost(entry.hit.Lane)
		recency := recencyFactor(entry.hit.StaleDays)
		if entry.hit.SupersededBy != "" {
			boost *= 0.65
		}
		entry.hit.Score = rrfSum * boost * recency
		vias := make([]string, 0, len(entry.vias))
		for v := range entry.vias {
			vias = append(vias, v)
		}
		sort.Strings(vias)
		entry.hit.Via = vias
		out = append(out, entry.hit)
	}
	sort.Slice(out, func(i, j int) bool {
		if math.Abs(out[i].Score-out[j].Score) < 1e-9 {
			return out[i].Slug < out[j].Slug
		}
		return out[i].Score > out[j].Score
	})
	return out
}

func laneAuthorityBoost(lane string) float64 {
	if schema.IsCanonicalLane(lane) {
		return 2.0
	}
	switch lane {
	case "daily", "inbox":
		return 1.3
	default:
		return 1.0
	}
}

func recencyFactor(staleDays int) float64 {
	if staleDays <= 30 {
		return 1.08
	}
	if staleDays <= 90 {
		return 1.0
	}
	if staleDays <= 365 {
		return 0.94
	}
	return 0.88
}

func classifyEvidence(hits []schema.SearchHit, query string) (schema.EvidenceStrength, bool) {
	if len(hits) == 0 {
		return schema.EvidenceNone, true
	}
	top := hits[0]
	// If the top hit only came from graph expansion or has very weak lexical overlap,
	// verify at least one meaningful query token appears or a relationship matched.
	if slices.Contains(top.Via, "relationship") || slices.Contains(top.Via, "alias") {
		return schema.EvidenceStrong, false
	}
	if top.Score >= 0.025 {
		return schema.EvidenceStrong, false
	}
	tokens := unicodeTokens(query)
	hay := strings.ToLower(top.Title + " " + top.Snippet + " " + top.Slug)
	matched := 0
	for _, t := range tokens {
		if strings.Contains(hay, strings.ToLower(t)) {
			matched++
		}
	}
	if len(tokens) > 0 && matched == 0 {
		return schema.EvidenceNone, true
	}
	return schema.EvidenceWeak, false
}

func scanCandidates(rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
}, arm string, weight float64) ([]rawCandidate, error) {
	var out []rawCandidate
	rank := 1
	for rows.Next() {
		var c rawCandidate
		var st string
		var score float64
		if err := rows.Scan(
			&c.scope.OrgID, &st, &c.scope.ScopeID,
			&c.slug, &c.lane, &c.title, &c.snippet, &score,
			&c.sourceOccurredAt, &c.updatedAt, &c.supersededBy,
		); err != nil {
			return nil, err
		}
		c.scope.ScopeType = schema.ScopeType(st)
		c.rank = rank
		c.arm = arm
		c.weight = weight
		out = append(out, c)
		rank++
	}
	return out, rows.Err()
}

func buildScopeFilter(alias string, scopes []schema.Scope, startIdx int) (string, []any) {
	var parts []string
	var args []any
	idx := startIdx
	for _, sc := range scopes {
		parts = append(parts, fmt.Sprintf("(%s.org_id = $%d AND %s.scope_type = $%d AND %s.scope_id = $%d)", alias, idx, alias, idx+1, alias, idx+2))
		args = append(args, sc.OrgID, string(sc.ScopeType), sc.ScopeID)
		idx += 3
	}
	return "(" + strings.Join(parts, " OR ") + ")", args
}

func buildTemporalEdgeFilter(alias string, pointInTime *time.Time, idx int) (string, []any) {
	if pointInTime == nil {
		return alias + ".valid_until IS NULL", nil
	}
	u := pointInTime.UTC()
	return fmt.Sprintf("(%s.valid_from IS NULL OR %s.valid_from <= $%d) AND (%s.valid_until IS NULL OR %s.valid_until > $%d)", alias, alias, idx, alias, alias, idx), []any{u}
}

func unicodeTokens(query string) []string {
	var out []string
	var cur strings.Builder
	seen := map[string]bool{}
	flush := func() {
		if cur.Len() == 0 {
			return
		}
		tok := strings.ToLower(cur.String())
		cur.Reset()
		if len([]rune(tok)) < 2 || stopWords[tok] || seen[tok] {
			return
		}
		seen[tok] = true
		out = append(out, tok)
	}
	for _, r := range query {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			cur.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	if len(out) > 24 {
		out = out[:24]
	}
	return out
}

func aliasSearchTerms(query string) []string {
	full := markdown.NormalizeAlias(query)
	tokens := unicodeTokens(query)
	seen := map[string]bool{}
	var terms []string
	add := func(t string) {
		t = markdown.NormalizeAlias(t)
		if t == "" || seen[t] {
			return
		}
		seen[t] = true
		terms = append(terms, t)
	}
	add(full)
	for _, t := range tokens {
		add(t)
	}
	// Also include adjacent bigrams so "Alice Smith" matches even inside longer queries.
	for i := 0; i+1 < len(tokens); i++ {
		add(tokens[i] + " " + tokens[i+1])
	}
	if len(terms) > 16 {
		terms = terms[:16]
	}
	return terms
}

func parseRelationalQuery(query string) relationalQuery {
	query = strings.TrimSpace(query)
	for _, re := range betweenPatterns {
		if m := re.FindStringSubmatch(query); len(m) == 3 {
			return relationalQuery{
				kind:  "between",
				left:  cleanEntityPhrase(m[1]),
				right: cleanEntityPhrase(m[2]),
			}
		}
	}
	for _, p := range fanoutPatterns {
		if m := p.re.FindStringSubmatch(query); len(m) == 2 {
			return relationalQuery{
				kind:      "fanout",
				seed:      cleanEntityPhrase(m[1]),
				linkTypes: p.linkTypes,
				direction: p.direction,
			}
		}
	}
	return relationalQuery{}
}

func cleanEntityPhrase(s string) string {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, " \t\r\n?.!,;:\"'`")
	for _, prefix := range []string{"the ", "a ", "an "} {
		if strings.HasPrefix(strings.ToLower(s), prefix) && len(s) > len(prefix) {
			return strings.TrimSpace(s[len(prefix):])
		}
	}
	return s
}
