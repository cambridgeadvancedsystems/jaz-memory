package eval

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

type EvalCase struct {
	Category      string     `json:"category"`
	Query         string     `json:"query"`
	ExpectedSlugs []string   `json:"expected_slugs"`
	ExpectAbstain bool       `json:"expect_abstain,omitempty"`
	PointInTime   *time.Time `json:"point_in_time,omitempty"`
	After         *time.Time `json:"after,omitempty"`
	Before        *time.Time `json:"before,omitempty"`
	IsGrep        bool       `json:"is_grep,omitempty"`
	GrepPrefix    string     `json:"grep_prefix,omitempty"`
}

type CategoryMetrics struct {
	Count               int     `json:"count"`
	RecallAt10          float64 `json:"recall_at_10"`
	MRR                 float64 `json:"mrr"`
	AbstentionPrecision float64 `json:"abstention_precision,omitempty"`
	P95LatencyMs        float64 `json:"p95_latency_ms"`
}

type BenchmarkReport struct {
	PageCount           int                        `json:"page_count"`
	NoiseFilteredCount  int64                      `json:"noise_filtered_count"`
	DBBytes             int64                      `json:"db_bytes"`
	TotalBodyBytes      int64                      `json:"total_body_bytes"`
	LinksTyped          int64                      `json:"links_typed"`
	SeedDurationMs      int64                      `json:"seed_duration_ms"`
	PlusOneEmailMs      float64                    `json:"plus_one_email_ms"`
	RecallAt10          float64                    `json:"recall_at_10"`
	MRR                 float64                    `json:"mrr"`
	AbstentionPrecision float64                    `json:"abstention_precision"`
	P95SearchLatencyMs  float64                    `json:"p95_search_latency_ms"`
	P95GrepLatencyMs    float64                    `json:"p95_grep_latency_ms"`
	ConcurrentLostWrite int                        `json:"concurrent_lost_writes"`
	ByCategory          map[string]CategoryMetrics `json:"by_category"`
}

// RunTier1ScaleBenchmark builds a realistic synthetic vault (wikiCount canonical pages
// + emailCount materialized emails with 70% noise) and evaluates 6 benchmark categories
// plus +1-email incremental index speed and 20-writer concurrency safety.
func RunTier1ScaleBenchmark(ctx context.Context, store *pgstore.Store, scope schema.Scope, wikiCount, emailCount int) (BenchmarkReport, error) {
	seedStart := time.Now()
	if err := seedSyntheticCorpus(ctx, store, scope, wikiCount, emailCount); err != nil {
		return BenchmarkReport{}, err
	}
	seedDurationMs := time.Since(seedStart).Milliseconds()

	// Measure +1 email single-page write + sync index latency.
	tEmail := time.Now()
	if _, err := store.WritePage(ctx, schema.WriteRequest{
		Scope:         scope,
		Slug:          "sources/email/2026/11/29/plus-one-latency-check",
		Content:       "---\ntitle: Follow-up on Vertex alloy quotation\ndate: 2026-11-29\n---\n\n# Follow-up on Vertex alloy quotation\n\nConfirmed Q4 tooling quote of USD 42,500 for [[projects/project-001]].\n",
		ChangeSource:  "ingest",
		EnqueueIngest: true,
		Provider:      "gmail",
		ExternalKey:   "msg-plus-one-check",
	}); err != nil {
		return BenchmarkReport{}, err
	}
	plusOneMs := float64(time.Since(tEmail).Microseconds()) / 1000.0

	// Measure 20 concurrent daily writers (must lose 0 bullets).
	lostWrites, err := stressConcurrentDailyAppends(ctx, store, scope, 20)
	if err != nil {
		return BenchmarkReport{}, err
	}
	_ = store.Analyze(ctx)

	cases := buildTier1Cases()
	var (
		searchLatencies []float64
		grepLatencies   []float64
		recallSum       float64
		mrrSum          float64
		nonAbstainCount int
		abstainTotal    int
		abstainCorrect  int
		byCat           = map[string][]float64{}
		byCatRecall     = map[string]float64{}
		byCatMRR        = map[string]float64{}
		byCatCount      = map[string]int{}
		byCatAbstainOK  = map[string]int{}
	)

	for _, tc := range cases {
		t0 := time.Now()
		var returned []string
		var abstained bool

		if tc.IsGrep {
			matches, gerr := store.Grep(ctx, schema.GrepOptions{
				Scopes:  []schema.Scope{scope},
				Pattern: tc.Query,
				Prefix:  tc.GrepPrefix,
				Limit:   10,
			})
			if gerr != nil {
				return BenchmarkReport{}, gerr
			}
			dur := float64(time.Since(t0).Microseconds()) / 1000.0
			grepLatencies = append(grepLatencies, dur)
			byCat[tc.Category] = append(byCat[tc.Category], dur)
			for _, m := range matches {
				returned = append(returned, m.Slug)
			}
			abstained = len(matches) == 0
		} else {
			resp, serr := store.Search(ctx, schema.SearchOptions{
				Scopes:      []schema.Scope{scope},
				Query:       tc.Query,
				After:       tc.After,
				Before:      tc.Before,
				PointInTime: tc.PointInTime,
				Limit:       10,
				Deep:        tc.Category == "multi_hop",
			})
			if serr != nil {
				return BenchmarkReport{}, serr
			}
			dur := float64(time.Since(t0).Microseconds()) / 1000.0
			searchLatencies = append(searchLatencies, dur)
			byCat[tc.Category] = append(byCat[tc.Category], dur)
			for _, h := range resp.Hits {
				returned = append(returned, h.Slug)
			}
			abstained = resp.Abstain
		}

		byCatCount[tc.Category]++
		if tc.ExpectAbstain {
			abstainTotal++
			if abstained {
				abstainCorrect++
				byCatAbstainOK[tc.Category]++
			}
			continue
		}
		rec, rr := scoreRetrieval(tc.ExpectedSlugs, returned)
		nonAbstainCount++
		recallSum += rec
		mrrSum += rr
		byCatRecall[tc.Category] += rec
		byCatMRR[tc.Category] += rr
	}

	stats, err := store.Stats(ctx, scope)
	if err != nil {
		return BenchmarkReport{}, err
	}

	catReport := make(map[string]CategoryMetrics, len(byCatCount))
	for cat, cnt := range byCatCount {
		m := CategoryMetrics{
			Count:        cnt,
			P95LatencyMs: percentile95(byCat[cat]),
		}
		if cat == "abstention" {
			m.AbstentionPrecision = float64(byCatAbstainOK[cat]) / float64(cnt)
		} else {
			m.RecallAt10 = byCatRecall[cat] / float64(cnt)
			m.MRR = byCatMRR[cat] / float64(cnt)
		}
		catReport[cat] = m
	}

	abstainPrec := 1.0
	if abstainTotal > 0 {
		abstainPrec = float64(abstainCorrect) / float64(abstainTotal)
	}
	return BenchmarkReport{
		PageCount:           int(stats.Pages),
		NoiseFilteredCount:  stats.NoiseChunks,
		DBBytes:             stats.DBBytes,
		TotalBodyBytes:      stats.TotalBodyBytes,
		LinksTyped:          stats.LinksTyped,
		SeedDurationMs:      seedDurationMs,
		PlusOneEmailMs:      plusOneMs,
		RecallAt10:          recallSum / float64(max(nonAbstainCount, 1)),
		MRR:                 mrrSum / float64(max(nonAbstainCount, 1)),
		AbstentionPrecision: abstainPrec,
		P95SearchLatencyMs:  percentile95(searchLatencies),
		P95GrepLatencyMs:    percentile95(grepLatencies),
		ConcurrentLostWrite: lostWrites,
		ByCategory:          catReport,
	}, nil
}

func seedSyntheticCorpus(ctx context.Context, store *pgstore.Store, scope schema.Scope, wikiCount, emailCount int) error {
	// Anchor companies, people, projects, and bi-temporal updates for deterministic evals.
	anchors := []struct {
		slug    string
		content string
		date    time.Time
	}{
		{
			slug: "companies/northstar-robotics",
			date: time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC),
			content: "---\ntitle: Northstar Robotics\naliases: [Northstar, NSR]\ndate: 2026-01-10\n---\n\n# Northstar Robotics\n\n## Current\n- Precision actuator manufacturer headquartered in Bristol.\n- Lead tooling partner for [[projects/project-001]].\n",
		},
		{
			slug: "companies/helix-dynamics",
			date: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
			content: "---\ntitle: Helix Dynamics\naliases: [Helix, HDX]\ndate: 2026-06-01\n---\n\n# Helix Dynamics\n\n## Current\n- Industrial motion control platform in Zurich.\n",
		},
		{
			slug: "companies/shenzhen-precision-mold",
			date: time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC),
			content: "---\ntitle: 深圳精密模具\naliases: [Shenzhen Precision Mold, 精密模具厂]\ndate: 2026-10-15\n---\n\n# 深圳精密模具\n\n## Current\n- CNC injection molding supplier quoting 14-day lead time on aluminum housing.\n",
		},
		{
			slug: "people/elena-rostova",
			date: time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC),
			content: "---\ntitle: Elena Rostova\naliases: [Elena, E. Rostova, erostova]\ndate: 2026-06-15\nrelations:\n  - target: companies/northstar-robotics\n    type: works_at\n    valid_from: \"2024-01-01\"\n    valid_until: \"2026-05-01\"\n    context: Former VP Engineering at Northstar Robotics\n  - target: companies/helix-dynamics\n    type: works_at\n    valid_from: \"2026-05-02\"\n    context: Chief Architect at Helix Dynamics\n---\n\n# Elena Rostova\n\n## Current\n- Chief Architect at [[companies/helix-dynamics]]. [Source: User, 2026-06-15]\n\n## History\n- VP Engineering at [[companies/northstar-robotics]] (2024-01-01 to 2026-05-01).\n\n## Relationships\n- [[people/lukasz-nowak]] - works with on servo calibration.\n",
		},
		{
			slug: "people/lukasz-nowak",
			date: time.Date(2026, 9, 20, 0, 0, 0, 0, time.UTC),
			content: "---\ntitle: Łukasz Nowak\naliases: [Lukasz, L. Nowak]\ndate: 2026-09-20\nrelations:\n  - target: companies/northstar-robotics\n    type: founder_of\n    valid_from: \"2023-03-01\"\n    context: Co-founder of Northstar Robotics\n---\n\n# Łukasz Nowak\n\n## Current\n- Co-founder of [[companies/northstar-robotics]].\n\n## Relationships\n- [[people/elena-rostova]] - works with on servo calibration.\n- [[projects/project-001]] - owns gearbox thermal validation.\n",
		},
		{
			slug: "projects/project-001",
			date: time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC),
			content: "---\ntitle: Project Atlas Actuator\naliases: [Atlas Actuator, INV-2026-8841]\ndate: 2026-11-20\n---\n\n# Project Atlas Actuator\n\n## Decisions\n- Selected titanium planetary gearset; tooling budget locked at £250,000 under contract INV-2026-8841.\n- Partnered with [[companies/northstar-robotics]] and [[companies/shenzhen-precision-mold]].\n",
		},
	}
	for _, a := range anchors {
		d := a.date
		if _, err := store.WritePage(ctx, schema.WriteRequest{
			Scope:            scope,
			Slug:             a.slug,
			Content:          a.content,
			ChangeSource:     "import",
			SourceOccurredAt: &d,
		}); err != nil {
			return err
		}
	}

	// Bulk-generate remaining wiki pages.
	for i := len(anchors); i < wikiCount; i++ {
		lane := []string{"projects", "people", "companies", "concepts", "notes"}[i%5]
		slug := fmt.Sprintf("%s/entity-%04d", lane, i)
		d := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%320)
		content := fmt.Sprintf("---\ntitle: Entity %04d %s\naliases: [ent-%04d]\ndate: %s\n---\n\n# Entity %04d\n\n## Current\n- Reference record %04d tracking milestone M%d with spec code SPEC-%04d.\n",
			i, lane, i, d.Format("2006-01-02"), i, i, i%12, i)
		if _, err := store.WritePage(ctx, schema.WriteRequest{
			Scope:            scope,
			Slug:             slug,
			Content:          content,
			ChangeSource:     "import",
			SourceOccurredAt: &d,
		}); err != nil {
			return err
		}
	}

	// Bulk-generate materialized emails (70% realistic noise: OTP/CI/newsletters; 30% substantive).
	// Use parallel workers for fast seeding at 20,000 emails.
	if emailCount <= 0 {
		return nil
	}
	const workers = 8
	ch := make(chan int, 256)
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range ch {
				d := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%680)
				slug := fmt.Sprintf("sources/email/%s/msg-%05d", d.Format("2006/01/02"), i)
				var content string
				if i%10 < 7 {
					switch i % 3 {
					case 0:
						content = fmt.Sprintf("## %s UTC - Your login verification code\n\n- From: no-reply@service.example\n\nYour one-time verification code is %06d. Do not share this OTP.\n", d.Format("2006-01-02"), 100000+i)
					case 1:
						content = fmt.Sprintf("## %s UTC - Weekly Digest & Newsletter\n\n- From: notifications@marketing.example\n\nWeekly industry roundup for Atlas Actuator updates. List-Unsubscribe: click to unsubscribe from this newsletter.\n", d.Format("2006-01-02"))
					default:
						content = fmt.Sprintf("## %s UTC - Run failed: CI workflow run #%d\n\n- From: notifications@github.example\n\nGitHub Actions build failed on branch feature-%d. Check logs.\n", d.Format("2006-01-02"), i, i)
					}
				} else {
					content = fmt.Sprintf("## %s UTC - Re: Supplier update #%05d\n\n- From: ops@partner%d.example\n\nConfirmed shipment batch BATCH-%05d for component rev %d.\n", d.Format("2006-01-02"), i, i%40, i, i%9)
				}
				if _, err := store.WritePage(ctx, schema.WriteRequest{
					Scope:            scope,
					Slug:             slug,
					Content:          content,
					ChangeSource:     "ingest",
					SourceOccurredAt: &d,
					EnqueueIngest:    true,
					Provider:         "gmail",
					ExternalKey:      fmt.Sprintf("ext-%05d", i),
				}); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	for i := 0; i < emailCount; i++ {
		ch <- i
	}
	close(ch)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

func buildTier1Cases() []EvalCase {
	march2026 := time.Date(2026, 3, 15, 0, 0, 0, 0, time.UTC)
	sep2026 := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

	return []EvalCase{
		// 1. Entity & alias lookup
		{Category: "entity_alias", Query: "Northstar", ExpectedSlugs: []string{"companies/northstar-robotics"}},
		{Category: "entity_alias", Query: "erostova", ExpectedSlugs: []string{"people/elena-rostova"}},
		{Category: "entity_alias", Query: "Atlas Actuator", ExpectedSlugs: []string{"projects/project-001"}},
		{Category: "entity_alias", Query: "HDX motion control", ExpectedSlugs: []string{"companies/helix-dynamics"}},
		{Category: "entity_alias", Query: "ent-0042", ExpectedSlugs: []string{"companies/entity-0042"}},

		// 2. Unicode + regex memory_grep
		{Category: "unicode_grep", Query: "深圳精密模具", ExpectedSlugs: []string{"companies/shenzhen-precision-mold"}},
		{Category: "unicode_grep", Query: "Łukasz Nowak", ExpectedSlugs: []string{"people/lukasz-nowak"}},
		{Category: "unicode_grep", Query: "INV-2026-8841", ExpectedSlugs: []string{"projects/project-001"}, IsGrep: true, GrepPrefix: "projects/"},
		{Category: "unicode_grep", Query: "£250,000", ExpectedSlugs: []string{"projects/project-001"}, IsGrep: true},
		{Category: "unicode_grep", Query: `SPEC-0099`, ExpectedSlugs: []string{"notes/entity-0099"}, IsGrep: true},

		// 3. Multi-hop & typed relationships
		{Category: "multi_hop", Query: "who founded Northstar Robotics", ExpectedSlugs: []string{"people/lukasz-nowak"}},
		{Category: "multi_hop", Query: "who works with Elena Rostova", ExpectedSlugs: []string{"people/lukasz-nowak"}},
		{Category: "multi_hop", Query: "what connects Elena Rostova and Northstar Robotics", ExpectedSlugs: []string{"people/lukasz-nowak", "people/elena-rostova"}},
		{Category: "multi_hop", Query: "who owns Project Atlas Actuator", ExpectedSlugs: []string{"people/lukasz-nowak"}},

		// 4. Bi-temporal knowledge updates & point-in-time queries
		{Category: "bitemporal", Query: "where does Elena Rostova work", ExpectedSlugs: []string{"companies/helix-dynamics"}},
		{Category: "bitemporal", Query: "where did Elena Rostova work", PointInTime: &march2026, ExpectedSlugs: []string{"companies/northstar-robotics"}},
		{Category: "bitemporal", Query: "who works at Northstar Robotics", PointInTime: &march2026, ExpectedSlugs: []string{"people/elena-rostova"}},
		{Category: "bitemporal", Query: "who works at Helix Dynamics", PointInTime: &sep2026, ExpectedSlugs: []string{"people/elena-rostova"}},

		// 5. Noise resistance (canonical fact buried under noisy emails mentioning Atlas Actuator)
		{Category: "noise_resistance", Query: "Atlas Actuator tooling budget titanium", ExpectedSlugs: []string{"projects/project-001"}},
		{Category: "noise_resistance", Query: "Vertex alloy quotation 42,500", ExpectedSlugs: []string{"sources/email/2026/11/29/plus-one-latency-check"}},

		// 6. Abstention (unanswerable queries must abstain)
		{Category: "abstention", Query: "quantum teleportation submarine blueprint xylophone", ExpectAbstain: true},
		{Category: "abstention", Query: "zanzibar flamingo bakery sourdough license", ExpectAbstain: true},
		{Category: "abstention", Query: "hyperion lunar mining lease agreement 2099", ExpectAbstain: true},
		{Category: "abstention", Query: "antarctic penguin telemetry satellite frequency", ExpectAbstain: true},
	}
}

func stressConcurrentDailyAppends(ctx context.Context, store *pgstore.Store, scope schema.Scope, writers int) (int, error) {
	day := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := store.AppendDaily(ctx, schema.AppendDailyRequest{
				Scope:   scope,
				Date:    day,
				Section: "Notes",
				Bullet:  fmt.Sprintf("Concurrent event marker #%02d", idx),
			})
			if err != nil {
				errCh <- err
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return writers, err
		}
	}
	page, err := store.GetPage(ctx, scope, "daily/2026-11-29", false)
	if err != nil {
		return writers, err
	}
	lost := 0
	for i := 0; i < writers; i++ {
		marker := fmt.Sprintf("Concurrent event marker #%02d", i)
		if !strings.Contains(page.BodyMD, marker) {
			lost++
		}
	}
	return lost, nil
}

func scoreRetrieval(expected, returned []string) (recall, rr float64) {
	if len(expected) == 0 {
		return 1, 1
	}
	hits := 0
	firstRank := 0
	for i, slug := range returned {
		if slices.Contains(expected, slug) {
			hits++
			if firstRank == 0 {
				firstRank = i + 1
			}
		}
	}
	recall = float64(hits) / float64(len(expected))
	if firstRank > 0 {
		rr = 1.0 / float64(firstRank)
	}
	return recall, rr
}

func percentile95(samples []float64) float64 {
	if len(samples) == 0 {
		return 0
	}
	cp := slices.Clone(samples)
	sort.Float64s(cp)
	idx := int(float64(len(cp)-1) * 0.95)
	return cp[idx]
}
