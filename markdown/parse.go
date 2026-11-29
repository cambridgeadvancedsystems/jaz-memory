package markdown

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"gopkg.in/yaml.v3"
)

type ParsedChunk struct {
	Index    int
	Body     string
	BodyHash string
	Headings string
}

type ParsedLink struct {
	TargetSlug    string
	LinkType      string
	LinkSource    string
	EpistemicKind schema.EpistemicKind
	Confidence    float32
	ValidFrom     *time.Time
	ValidUntil    *time.Time
	Display       string
	Context       string
}

type ParsedPage struct {
	Slug             string
	Lane             string
	Title            string
	Aliases          []string
	Frontmatter      map[string]any
	Body             string
	Raw              string
	HeadingsText     string
	SourceOccurredAt *time.Time
	SupersededBy     string
	Chunks           []ParsedChunk
	Links            []ParsedLink
}

var (
	wikiLinkRE    = regexp.MustCompile(`\[\[([^\]|]+)(?:\|([^\]]+))?\]\]`)
	fencedCodeRE  = regexp.MustCompile("(?s)```.*?```")
	inlineCodeRE  = regexp.MustCompile("`[^`]*`")
	paragraphRE   = regexp.MustCompile(`\n{2,}`)
	dateRangeRE   = regexp.MustCompile(`\((\d{4}(?:-\d{2}(?:-\d{2})?)?)\s*(?:to|-|–|—)\s*(\d{4}(?:-\d{2}(?:-\d{2})?)?)\)`)
	singleDateRE  = regexp.MustCompile(`\b(20\d{2}-\d{2}-\d{2})\b`)
	headingHashRE = regexp.MustCompile(`\s+#+\s*$`)
)

func Parse(slug, raw string) ParsedPage {
	lane := schema.LaneFromSlug(slug)
	normalized := strings.ReplaceAll(raw, "\r\n", "\n")
	fm, body := parseFrontmatter(normalized)
	if fm == nil {
		fm = map[string]any{}
	}
	title := firstString(fm["title"])
	if title == "" {
		title = firstHeading(body)
	}
	if title == "" {
		title = titleFromSlug(slug)
	}
	aliases := uniqueAliases(append([]string{title, slugTailWords(slug)}, stringSlice(fm["aliases"])...))
	occurred := parseFrontmatterTime(fm, slug)
	supersededBy := ""
	if ref := firstString(fm["superseded_by"]); ref != "" {
		if cleaned, err := schema.CleanSlug(stripWikiBrackets(ref)); err == nil {
			supersededBy = cleaned
		}
	}
	headings := extractAllHeadings(body)
	clean := stripCode(body)
	links := extractLinks(slug, fm, clean, occurred)
	chunks := splitChunks(title, body)
	return ParsedPage{
		Slug:             slug,
		Lane:             lane,
		Title:            title,
		Aliases:          aliases,
		Frontmatter:      fm,
		Body:             body,
		Raw:              normalized,
		HeadingsText:     headings,
		SourceOccurredAt: occurred,
		SupersededBy:     supersededBy,
		Chunks:           chunks,
		Links:            links,
	}
}

func NormalizeAlias(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	s = strings.ReplaceAll(s, "_", " ")
	s = strings.ReplaceAll(s, "-", " ")
	return strings.Join(strings.Fields(s), " ")
}

func stripWikiBrackets(v string) string {
	v = strings.TrimSpace(v)
	v = strings.TrimPrefix(v, "[[")
	v = strings.TrimSuffix(v, "]]")
	if i := strings.IndexAny(v, "|#"); i >= 0 {
		v = v[:i]
	}
	return strings.TrimSpace(v)
}

func parseFrontmatter(raw string) (map[string]any, string) {
	if !strings.HasPrefix(raw, "---\n") {
		return nil, raw
	}
	lines := strings.SplitAfter(raw, "\n")
	offset := len(lines[0])
	for i := 1; i < len(lines); i++ {
		trimmed := strings.TrimSpace(lines[i])
		nextOffset := offset + len(lines[i])
		if trimmed != "---" {
			offset = nextOffset
			continue
		}
		block := raw[len(lines[0]):offset]
		rest := raw[nextOffset:]
		out := map[string]any{}
		if strings.TrimSpace(block) != "" {
			if err := yaml.Unmarshal([]byte(block), &out); err != nil {
				return nil, raw
			}
		}
		return out, rest
	}
	return nil, raw
}

func parseFrontmatterTime(fm map[string]any, slug string) *time.Time {
	for _, key := range []string{"occurred_at", "date", "opened", "updated", "created"} {
		if t := parseFlexibleTime(fm[key]); t != nil {
			return t
		}
	}
	if m := singleDateRE.FindStringSubmatch(slug); len(m) == 2 {
		if parsed, err := time.Parse("2006-01-02", m[1]); err == nil {
			u := parsed.UTC()
			return &u
		}
	}
	return nil
}

func parseFlexibleTime(v any) *time.Time {
	switch tv := v.(type) {
	case time.Time:
		if tv.IsZero() {
			return nil
		}
		u := tv.UTC()
		return &u
	case string:
		s := strings.TrimSpace(tv)
		if s == "" {
			return nil
		}
		for _, layout := range []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02", "2006-01", "2006"} {
			if parsed, err := time.Parse(layout, s); err == nil {
				u := parsed.UTC()
				return &u
			}
		}
	}
	return nil
}

func extractLinks(fromSlug string, fm map[string]any, cleanBody string, pageTime *time.Time) []ParsedLink {
	var links []ParsedLink
	links = append(links, extractFrontmatterLinks(fromSlug, fm, pageTime)...)

	sectionLevel := 0
	sectionKind := ""
	for line := range strings.SplitSeq(cleanBody, "\n") {
		if level, heading := markdownHeading(line); level > 0 {
			switch {
			case heading == "relationships" || heading == "relations" || heading == "people" || heading == "projects" || heading == "current" || heading == "history" || heading == "preferences" || heading == "decisions" || heading == "open loops":
				sectionLevel = level
				sectionKind = heading
			case sectionLevel > 0 && level <= sectionLevel:
				sectionLevel = 0
				sectionKind = ""
			}
		}
		matches := wikiLinkRE.FindAllStringSubmatchIndex(line, -1)
		if len(matches) == 0 {
			continue
		}
		context := compactContext(line, 240)
		epistemic := epistemicFromSection(sectionKind)
		validFrom, validUntil := extractTemporalWindow(line, sectionKind, pageTime)

		for _, m := range matches {
			rawTarget := strings.TrimSpace(strings.SplitN(line[m[2]:m[3]], "#", 2)[0])
			targetSlug, err := schema.CleanSlug(rawTarget)
			if err != nil || targetSlug == fromSlug {
				continue
			}
			display := ""
			if m[4] >= 0 {
				display = strings.TrimSpace(line[m[4]:m[5]])
			}
			inSource := sourceMarkerBefore(line, m[0])
			links = append(links, ParsedLink{
				TargetSlug:    targetSlug,
				LinkType:      "reference",
				LinkSource:    "explicit",
				EpistemicKind: epistemic,
				Confidence:    1.0,
				ValidFrom:     validFrom,
				ValidUntil:    validUntil,
				Display:       display,
				Context:       context,
			})
			if inSource {
				continue
			}
			if relType, ok := inferRelationType(fromSlug, targetSlug, line, sectionKind); ok {
				links = append(links, ParsedLink{
					TargetSlug:    targetSlug,
					LinkType:      relType,
					LinkSource:    "relationship",
					EpistemicKind: epistemic,
					Confidence:    0.95,
					ValidFrom:     validFrom,
					ValidUntil:    validUntil,
					Display:       display,
					Context:       context,
				})
			}
		}
	}
	return dedupeLinks(links)
}

func extractFrontmatterLinks(fromSlug string, fm map[string]any, pageTime *time.Time) []ParsedLink {
	var out []ParsedLink
	for _, key := range []string{"project", "company", "person", "owner", "parent"} {
		raw := firstString(fm[key])
		if raw == "" {
			continue
		}
		cleaned, err := schema.CleanSlug(stripWikiBrackets(raw))
		if err != nil || cleaned == fromSlug {
			continue
		}
		linkType := "reference"
		if key == "owner" {
			linkType = "owns"
		}
		out = append(out, ParsedLink{
			TargetSlug:    cleaned,
			LinkType:      linkType,
			LinkSource:    "frontmatter",
			EpistemicKind: schema.EpistemicFact,
			Confidence:    1.0,
			ValidFrom:     pageTime,
			Context:       "frontmatter:" + key,
		})
	}
	rels, ok := fm["relations"].([]any)
	if !ok {
		return out
	}
	for _, item := range rels {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		targetRaw := firstString(m["target"])
		if targetRaw == "" {
			targetRaw = firstString(m["to"])
		}
		targetSlug, err := schema.CleanSlug(stripWikiBrackets(targetRaw))
		if err != nil || targetSlug == fromSlug {
			continue
		}
		relType := normalizeRelationName(firstString(m["type"]))
		if relType == "" {
			relType = "reference"
		}
		vf := parseFlexibleTime(m["valid_from"])
		if vf == nil {
			vf = pageTime
		}
		vu := parseFlexibleTime(m["valid_until"])
		ep := parseEpistemicKind(firstString(m["epistemic_kind"]))
		out = append(out, ParsedLink{
			TargetSlug:    targetSlug,
			LinkType:      relType,
			LinkSource:    "frontmatter",
			EpistemicKind: ep,
			Confidence:    1.0,
			ValidFrom:     vf,
			ValidUntil:    vu,
			Context:       compactContext(firstString(m["context"]), 240),
		})
	}
	return out
}

func extractTemporalWindow(line, sectionKind string, pageTime *time.Time) (*time.Time, *time.Time) {
	if m := dateRangeRE.FindStringSubmatch(line); len(m) == 3 {
		return parseFlexibleTime(m[1]), parseFlexibleTime(m[2])
	}
	if sectionKind == "history" {
		if m := singleDateRE.FindStringSubmatch(line); len(m) == 2 {
			t := parseFlexibleTime(m[1])
			return nil, t
		}
		return nil, pageTime
	}
	if m := singleDateRE.FindStringSubmatch(line); len(m) == 2 {
		return parseFlexibleTime(m[1]), nil
	}
	return pageTime, nil
}

func inferRelationType(fromSlug, toSlug, line, sectionKind string) (string, bool) {
	fromLane := schema.LaneFromSlug(fromSlug)
	toLane := schema.LaneFromSlug(toSlug)
	if !schema.IsCanonicalLane(fromLane) || !schema.IsCanonicalLane(toLane) {
		return "", false
	}
	lower := strings.ToLower(line)
	switch {
	case containsAny(lower, "contradicts", "conflicts with", "superseded by"):
		return "contradicts", true
	case containsAny(lower, "blocked by", "blocks", "waiting on"):
		return "blocks", true
	case containsAny(lower, "friend", "friends"):
		if fromLane == "people" && toLane == "people" {
			return "friend", true
		}
	case containsAny(lower, "works with", "worked with", "collaborat", "partner"):
		return "works_with", true
	case containsAny(lower, "founded", "founder", "co-founder", "cofounder", "started"):
		return "founder_of", true
	case containsAny(lower, "invested in", "invests in", "investor", "backed"):
		return "invested_in", true
	case containsAny(lower, "advises", "advised", "advisor", "advisory", "board member"):
		return "advises", true
	case containsAny(lower, "works at", "works for", "worked at", "worked for", "employed by", "director of", "director at", "head of", "ceo of", "cto of", "vp of", "runs engineering at", "leads"):
		return "works_at", true
	case containsAny(lower, "owns", "owner of", "maintains", "responsible for"):
		return "owns", true
	}
	if sectionKind == "relationships" || sectionKind == "relations" {
		return "works_with", true
	}
	return "", false
}

func normalizeRelationName(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.ReplaceAll(s, " ", "_")
	s = strings.ReplaceAll(s, "-", "_")
	switch s {
	case "works_at", "works_with", "founder_of", "invested_in", "advises", "friend", "owns", "blocks", "contradicts", "reference":
		return s
	default:
		return ""
	}
}

func epistemicFromSection(sectionKind string) schema.EpistemicKind {
	switch sectionKind {
	case "preferences":
		return schema.EpistemicPreference
	case "decisions":
		return schema.EpistemicDecision
	case "open loops":
		return schema.EpistemicOpenLoop
	default:
		return schema.EpistemicFact
	}
}

func parseEpistemicKind(raw string) schema.EpistemicKind {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "decision":
		return schema.EpistemicDecision
	case "preference":
		return schema.EpistemicPreference
	case "open_loop":
		return schema.EpistemicOpenLoop
	case "inference":
		return schema.EpistemicInference
	default:
		return schema.EpistemicFact
	}
}

func splitChunks(title, body string) []ParsedChunk {
	text := strings.TrimSpace(body)
	if text == "" {
		text = title
	}
	paragraphs := paragraphRE.Split(text, -1)
	var chunks []ParsedChunk
	var b strings.Builder
	var curHeadings []string
	flush := func() {
		chunk := strings.TrimSpace(b.String())
		if chunk == "" {
			return
		}
		chunks = append(chunks, ParsedChunk{
			Index:    len(chunks),
			Body:     chunk,
			BodyHash: schema.DigestFull(chunk),
			Headings: strings.Join(curHeadings, " "),
		})
		b.Reset()
		curHeadings = nil
	}
	for _, p := range paragraphs {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if b.Len() > 0 && b.Len()+len(p)+2 > 1400 {
			flush()
		}
		for line := range strings.SplitSeq(p, "\n") {
			if lvl, h := markdownHeading(line); lvl > 0 && h != "" {
				curHeadings = append(curHeadings, h)
			}
		}
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		b.WriteString(p)
	}
	flush()
	if len(chunks) == 0 {
		chunks = append(chunks, ParsedChunk{
			Index:    0,
			Body:     title,
			BodyHash: schema.DigestFull(title),
			Headings: title,
		})
	}
	return chunks
}

func extractAllHeadings(body string) string {
	var hs []string
	for line := range strings.SplitSeq(body, "\n") {
		if lvl, h := markdownHeading(line); lvl > 0 && h != "" {
			hs = append(hs, h)
		}
	}
	return strings.Join(hs, " ")
}

func dedupeLinks(links []ParsedLink) []ParsedLink {
	seen := make(map[string]bool, len(links))
	out := make([]ParsedLink, 0, len(links))
	for _, l := range links {
		vfKey := ""
		if l.ValidFrom != nil {
			vfKey = l.ValidFrom.UTC().Format(time.RFC3339)
		}
		key := l.TargetSlug + "\x00" + l.LinkType + "\x00" + l.LinkSource + "\x00" + vfKey
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, l)
	}
	return out
}

func stripCode(body string) string {
	body = fencedCodeRE.ReplaceAllStringFunc(body, func(s string) string {
		return strings.Repeat(" ", len(s))
	})
	body = inlineCodeRE.ReplaceAllStringFunc(body, func(s string) string {
		return strings.Repeat(" ", len(s))
	})
	return body
}

func markdownHeading(line string) (int, string) {
	trimmed := strings.TrimSpace(line)
	if !strings.HasPrefix(trimmed, "#") {
		return 0, ""
	}
	level := 0
	for level < len(trimmed) && level < 6 && trimmed[level] == '#' {
		level++
	}
	if level == 0 || level >= len(trimmed) || trimmed[level] != ' ' {
		return 0, ""
	}
	h := strings.TrimSpace(headingHashRE.ReplaceAllString(strings.TrimSpace(trimmed[level:]), ""))
	h = strings.ToLower(strings.Join(strings.Fields(h), " "))
	return level, h
}

func sourceMarkerBefore(line string, offset int) bool {
	if offset <= 0 {
		return false
	}
	prefix := strings.ToLower(line[:offset])
	return strings.Contains(prefix, "[source:") || strings.Contains(prefix, "source:")
}

func firstHeading(body string) string {
	for line := range strings.SplitSeq(body, "\n") {
		if after, ok := strings.CutPrefix(strings.TrimSpace(line), "# "); ok {
			return strings.TrimSpace(after)
		}
	}
	return ""
}

func titleFromSlug(slug string) string {
	words := strings.Fields(slugTailWords(slug))
	if len(words) == 0 {
		return slug
	}
	for i, w := range words {
		runes := []rune(w)
		if len(runes) > 0 {
			runes[0] = unicode.ToUpper(runes[0])
			words[i] = string(runes)
		}
	}
	return strings.Join(words, " ")
}

func slugTailWords(slug string) string {
	parts := strings.Split(slug, "/")
	return strings.ReplaceAll(parts[len(parts)-1], "-", " ")
}

func uniqueAliases(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, v := range in {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		norm := NormalizeAlias(v)
		if norm == "" || seen[norm] {
			continue
		}
		seen[norm] = true
		out = append(out, v)
	}
	return out
}

func stringSlice(v any) []string {
	switch tv := v.(type) {
	case []string:
		return slices.Clone(tv)
	case []any:
		out := make([]string, 0, len(tv))
		for _, item := range tv {
			if s := firstString(item); s != "" {
				out = append(out, s)
			}
		}
		return out
	case string:
		if s := strings.TrimSpace(tv); s != "" {
			return []string{s}
		}
	}
	return nil
}

func firstString(v any) string {
	switch tv := v.(type) {
	case string:
		return strings.TrimSpace(tv)
	case fmt.Stringer:
		return strings.TrimSpace(tv.String())
	case nil:
		return ""
	default:
		return strings.TrimSpace(fmt.Sprint(tv))
	}
}

func compactContext(s string, maxLen int) string {
	s = strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
	if len(s) > maxLen {
		return s[:maxLen]
	}
	return s
}

func containsAny(s string, needles ...string) bool {
	for _, n := range needles {
		if strings.Contains(s, n) {
			return true
		}
	}
	return false
}
