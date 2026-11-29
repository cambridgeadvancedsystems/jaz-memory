package eval

import (
	"context"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

type ShadowReport struct {
	ImportedPages    int     `json:"imported_pages"`
	SkippedPages     int     `json:"skipped_pages"`
	ImportDurationMs int64   `json:"import_duration_ms"`
	RawMarkdownBytes int64   `json:"raw_markdown_bytes"`
	PGDBBytes        int64   `json:"pg_db_bytes"`
	Chunks           int64   `json:"chunks"`
	NoiseChunks      int64   `json:"noise_chunks"`
	LinksTotal       int64   `json:"links_total"`
	LinksExplicit    int64   `json:"links_explicit"`
	LinksTyped       int64   `json:"links_typed"`
	UnresolvedLinks  int64   `json:"unresolved_links"`
	QueryCount       int     `json:"query_count"`
	P50LatencyMs     float64 `json:"p50_latency_ms"`
	P95LatencyMs     float64 `json:"p95_latency_ms"`
	HitRate          float64 `json:"hit_rate"`
}

// RunShadowReplay imports a read-only local Markdown vault directory into Postgres
// and replays a list of queries to measure import speed, DB footprint, typed links,
// noise filtering, and query latency.
func RunShadowReplay(ctx context.Context, store *pgstore.Store, scope schema.Scope, dir string, queries []string) (ShadowReport, error) {
	t0 := time.Now()
	imp, err := store.ImportDir(ctx, scope, dir, "shadow")
	if err != nil {
		return ShadowReport{}, err
	}
	importMs := time.Since(t0).Milliseconds()

	stats, err := store.Stats(ctx, scope)
	if err != nil {
		return ShadowReport{}, err
	}

	var latencies []float64
	hits := 0
	for _, q := range queries {
		qt := time.Now()
		resp, err := store.Search(ctx, schema.SearchOptions{
			Scopes: []schema.Scope{scope},
			Query:  q,
			Limit:  10,
		})
		if err != nil {
			return ShadowReport{}, err
		}
		latencies = append(latencies, float64(time.Since(qt).Microseconds())/1000.0)
		if len(resp.Hits) > 0 && !resp.Abstain {
			hits++
		}
	}

	hitRate := 0.0
	if len(queries) > 0 {
		hitRate = float64(hits) / float64(len(queries))
	}
	return ShadowReport{
		ImportedPages:    imp.Imported,
		SkippedPages:     imp.Skipped,
		ImportDurationMs: importMs,
		RawMarkdownBytes: stats.TotalBodyBytes,
		PGDBBytes:        stats.DBBytes,
		Chunks:           stats.Chunks,
		NoiseChunks:      stats.NoiseChunks,
		LinksTotal:       stats.LinksTotal,
		LinksExplicit:    stats.LinksExplicit,
		LinksTyped:       stats.LinksTyped,
		UnresolvedLinks:  stats.UnresolvedLinks,
		QueryCount:       len(queries),
		P50LatencyMs:     percentileAt(latencies, 0.50),
		P95LatencyMs:     percentileAt(latencies, 0.95),
		HitRate:          hitRate,
	}, nil
}

func percentileAt(samples []float64, p float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	cp := make([]float64, len(samples))
	copy(cp, samples)
	for i := 1; i < len(cp); i++ {
		for j := i; j > 0 && cp[j] < cp[j-1]; j-- {
			cp[j], cp[j-1] = cp[j-1], cp[j]
		}
	}
	idx := int(float64(len(cp)-1) * p)
	return cp[idx]
}
