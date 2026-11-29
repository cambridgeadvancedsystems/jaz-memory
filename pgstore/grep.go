package pgstore

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/cambridgeadvancedsystems/jaz-memory/markdown"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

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

// Grep provides fast 0-pod literal/regex search across scoped pages using pg_trgm
// GIN indexes + text_pattern_ops slug prefixes, returning file paths and line numbers.
func (s *Store) Grep(ctx context.Context, opts schema.GrepOptions) ([]schema.GrepMatch, error) {
	pattern := strings.TrimSpace(opts.Pattern)
	if pattern == "" || len(opts.Scopes) == 0 {
		return nil, nil
	}
	for _, sc := range opts.Scopes {
		if !schema.ValidScope(sc) {
			return nil, schema.ErrInvalidScope
		}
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
