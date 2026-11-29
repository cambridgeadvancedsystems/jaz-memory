package dream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/markdown"
	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

const (
	DefaultBatchLimit     = 40
	DefaultMicroThreshold = 25
	DefaultLeaseTTL       = 10 * time.Minute
)

type Promotion struct {
	TargetSlug    string               `json:"target_slug"`
	Section       string               `json:"section"`
	Bullet        string               `json:"bullet"`
	EpistemicKind schema.EpistemicKind `json:"epistemic_kind,omitempty"`
	SourceSlugs   []string             `json:"source_slugs"`
}

type EdgeInvalidation struct {
	FromSlug   string `json:"from_slug"`
	ToSlug     string `json:"to_slug"`
	LinkType   string `json:"link_type"`
	ValidUntil string `json:"valid_until"`
	Reason     string `json:"reason"`
}

type Contradiction struct {
	FromSlug string `json:"from_slug"`
	ToSlug   string `json:"to_slug"`
	Context  string `json:"context"`
}

type ReviewCandidate struct {
	Candidate   string   `json:"candidate"`
	Reason      string   `json:"reason"`
	SourceSlugs []string `json:"source_slugs"`
}

type Plan struct {
	Summary       string             `json:"summary"`
	LongTerm      string             `json:"long_term,omitempty"`
	ShortTerm     string             `json:"short_term,omitempty"`
	Promotions    []Promotion        `json:"promotions,omitempty"`
	Invalidations []EdgeInvalidation `json:"invalidations,omitempty"`
	Contradictions []Contradiction   `json:"contradictions,omitempty"`
	Review        []ReviewCandidate  `json:"review,omitempty"`
	Skipped       []string           `json:"skipped,omitempty"`
}

type ConsolidationInput struct {
	Scope     schema.Scope
	Date      time.Time
	LongTerm  string
	ShortTerm string
	Canonical []schema.PageSummary
	Sources   []schema.Page
}

// Consolidator produces a sleep-time consolidation Plan from leased sources and
// current horizons (implemented by jaz-cloud's LLM provider or tests).
type Consolidator interface {
	Consolidate(ctx context.Context, in ConsolidationInput) (Plan, string, error)
}

type Runner struct {
	Store        *pgstore.Store
	Consolidator Consolidator
	BatchLimit   int
	LeaseTTL     time.Duration
}

type RunOptions struct {
	Scope       schema.Scope
	TriggerKind string // nightly | micro | manual
	Date        time.Time
	BatchLimit  int
	Heartbeat   func(detail string)
}

func (r *Runner) Run(ctx context.Context, opts RunOptions) (schema.DreamRun, error) {
	if r.Store == nil {
		return schema.DreamRun{}, errors.New("dream store is required")
	}
	if r.Consolidator == nil {
		return schema.DreamRun{}, errors.New("dream consolidator is required")
	}
	if !schema.ValidScope(opts.Scope) {
		return schema.DreamRun{}, schema.ErrInvalidScope
	}
	day := opts.Date
	if day.IsZero() {
		day = time.Now().UTC()
	}
	batchLimit := opts.BatchLimit
	if batchLimit <= 0 {
		batchLimit = r.BatchLimit
	}
	if batchLimit <= 0 {
		batchLimit = DefaultBatchLimit
	}
	leaseTTL := r.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultLeaseTTL
	}

	run, err := r.Store.StartDreamRun(ctx, opts.Scope, opts.TriggerKind, "")
	if err != nil {
		return schema.DreamRun{}, err
	}

	var (
		completedSlugs []string
		leasedSlugs    []string
		warnings       []string
		pagesChanged   int
		runSlug        string
		reviewSlug     string
		modelUsed      string
	)
	finalStatus := "failed"
	defer func() {
		// Release any unfinished leased items so they re-enter the pending queue cleanly.
		if finalStatus != "completed" && len(leasedSlugs) > 0 {
			relCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_ = r.Store.SettleSources(relCtx, opts.Scope.OrgID, run.ID, nil, leasedSlugs)
		}
		finCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = r.Store.FinishDreamRun(finCtx, opts.Scope.OrgID, run.ID, finalStatus, modelUsed, len(completedSlugs), pagesChanged, runSlug, reviewSlug, warnings)
	}()

	items, err := r.Store.LeasePendingSources(ctx, opts.Scope, run.ID, batchLimit, leaseTTL)
	if err != nil {
		return run, err
	}
	for _, it := range items {
		leasedSlugs = append(leasedSlugs, it.Slug)
	}

	// Keep lease alive while LLM consolidation executes.
	stopHB := startLeaseHeartbeat(ctx, leaseTTL/3, func() {
		_ = r.Store.ExtendIngestLease(ctx, opts.Scope.OrgID, run.ID, leaseTTL)
		if opts.Heartbeat != nil {
			opts.Heartbeat("dream_consolidating:" + run.ID)
		}
	})
	defer stopHB()

	sources := make([]schema.Page, 0, len(items))
	for _, it := range items {
		p, gerr := r.Store.GetPage(ctx, opts.Scope, it.Slug, false)
		if gerr != nil {
			completedSlugs = append(completedSlugs, it.Slug)
			continue
		}
		sources = append(sources, p)
	}

	longTerm, longVer := loadOptionalPage(ctx, r.Store, opts.Scope, schema.SlugLongTerm)
	shortTerm, shortVer := loadOptionalPage(ctx, r.Store, opts.Scope, schema.SlugShortTerm)
	canonical, err := r.Store.ListPages(ctx, schema.ListOptions{
		Scopes: []schema.Scope{opts.Scope},
		Limit:  250,
	})
	if err != nil {
		return run, err
	}

	plan, model, err := r.Consolidator.Consolidate(ctx, ConsolidationInput{
		Scope:     opts.Scope,
		Date:      day,
		LongTerm:  longTerm,
		ShortTerm: shortTerm,
		Canonical: canonical,
		Sources:   sources,
	})
	if err != nil {
		return run, err
	}
	modelUsed = model

	// 1. Apply horizon updates with optimistic CAS so live concurrent edits are never clobbered.
	if strings.TrimSpace(plan.LongTerm) != "" && strings.TrimSpace(plan.LongTerm) != strings.TrimSpace(longTerm) {
		if _, werr := r.Store.WritePage(ctx, schema.WriteRequest{
			Scope:           opts.Scope,
			Slug:            schema.SlugLongTerm,
			Content:         plan.LongTerm,
			ExpectedVersion: longVer,
			ChangeSource:    "dream",
			DreamRunID:      run.ID,
			ActorUserID:     "dream",
			Summary:         "dream long-term promotion",
			AllowLongTerm:   true,
		}); werr != nil {
			warnings = append(warnings, "LONG_TERM update skipped: "+werr.Error())
		} else {
			pagesChanged++
		}
	}
	if strings.TrimSpace(plan.ShortTerm) != "" && strings.TrimSpace(plan.ShortTerm) != strings.TrimSpace(shortTerm) {
		if _, werr := r.Store.WritePage(ctx, schema.WriteRequest{
			Scope:           opts.Scope,
			Slug:            schema.SlugShortTerm,
			Content:         plan.ShortTerm,
			ExpectedVersion: shortVer,
			ChangeSource:    "dream",
			DreamRunID:      run.ID,
			ActorUserID:     "dream",
			Summary:         "dream short-term pruning",
		}); werr != nil {
			warnings = append(warnings, "SHORT_TERM update skipped: "+werr.Error())
		} else {
			pagesChanged++
		}
	}

	// 2. Apply canonical page promotions with CAS retry so concurrent live edits are preserved.
	var promoted []Promotion
	review := append([]ReviewCandidate(nil), plan.Review...)
	for _, pr := range plan.Promotions {
		ok, reason := r.applyPromotionWithRetry(ctx, opts.Scope, run.ID, pr)
		if ok {
			promoted = append(promoted, pr)
			pagesChanged++
		} else {
			review = append(review, ReviewCandidate{
				Candidate:   pr.Bullet,
				Reason:      reason,
				SourceSlugs: pr.SourceSlugs,
			})
		}
	}

	// 3. Apply bi-temporal edge invalidations (non-destructive belief revision).
	for _, inv := range plan.Invalidations {
		until := day.UTC()
		if parsed, perr := time.Parse("2006-01-02", strings.TrimSpace(inv.ValidUntil)); perr == nil {
			until = parsed.UTC()
		}
		if _, ierr := r.Store.InvalidateEdge(ctx, opts.Scope, inv.FromSlug, inv.ToSlug, inv.LinkType, until, nil); ierr != nil {
			warnings = append(warnings, fmt.Sprintf("invalidate %s->%s: %v", inv.FromSlug, inv.ToSlug, ierr))
		}
	}

	// 4. Record contradiction edges.
	for _, ctr := range plan.Contradictions {
		now := day.UTC()
		if cerr := r.Store.AddTypedEdge(ctx, opts.Scope, ctr.FromSlug, ctr.ToSlug, "contradicts", "dream", schema.EpistemicInference, &now, nil, ctr.Context); cerr != nil {
			warnings = append(warnings, fmt.Sprintf("contradiction %s<->%s: %v", ctr.FromSlug, ctr.ToSlug, cerr))
		}
	}

	// 5. Write dream run & optional review pages.
	suffix := fmt.Sprintf("%s-%s", day.UTC().Format("2006-01-02-1504"), shortID(run.ID))
	runSlug = "dreams/runs/" + suffix
	if _, err := r.Store.WritePage(ctx, schema.WriteRequest{
		Scope:        opts.Scope,
		Slug:         runSlug,
		Content:      renderRunMarkdown(day, run.ID, modelUsed, plan.Summary, leasedSlugs, promoted, review, warnings),
		ChangeSource: "dream",
		DreamRunID:   run.ID,
		ActorUserID:  "dream",
		Summary:      "dream run report",
	}); err != nil {
		return run, err
	}
	if len(review) > 0 {
		reviewSlug = "dreams/review/dream-" + suffix
		if _, err := r.Store.WritePage(ctx, schema.WriteRequest{
			Scope:        opts.Scope,
			Slug:         reviewSlug,
			Content:      renderReviewMarkdown(day, run.ID, review),
			ChangeSource: "dream",
			DreamRunID:   run.ID,
			ActorUserID:  "dream",
			Summary:      "dream review candidates",
		}); err != nil {
			return run, err
		}
	}

	// 6. Settle all processed sources atomically.
	completedSlugs = leasedSlugs
	if err := r.Store.SettleSources(ctx, opts.Scope.OrgID, run.ID, completedSlugs, nil); err != nil {
		return run, err
	}

	finalStatus = "completed"
	now := time.Now().UTC()
	run.Status = finalStatus
	run.Model = modelUsed
	run.SourcesProcessed = len(completedSlugs)
	run.PagesChanged = pagesChanged
	run.RunSlug = runSlug
	run.ReviewSlug = reviewSlug
	run.Warnings = warnings
	run.FinishedAt = &now
	return run, nil
}

func (r *Runner) applyPromotionWithRetry(ctx context.Context, scope schema.Scope, dreamRunID string, pr Promotion) (bool, string) {
	slug, err := schema.CleanSlug(pr.TargetSlug)
	if err != nil {
		return false, "invalid target_slug"
	}
	if !schema.IsCanonicalLane(schema.LaneFromSlug(slug)) {
		return false, "target_slug is not a canonical lane"
	}
	bullet := strings.TrimSpace(pr.Bullet)
	if bullet == "" {
		return false, "empty bullet"
	}
	for attempt := 0; attempt < 3; attempt++ {
		cur, err := r.Store.GetPage(ctx, scope, slug, false)
		var (
			baseContent string
			expectedVer string
		)
		if err != nil {
			var nf *schema.NotFoundError
			if !errors.As(err, &nf) {
				return false, err.Error()
			}
			baseContent = fmt.Sprintf("---\ntitle: %s\n---\n\n# %s\n", slug, slug)
			expectedVer = ""
		} else {
			if strings.Contains(cur.BodyMD, bullet) {
				return false, "already present"
			}
			baseContent = cur.BodyMD
			expectedVer = cur.Version
		}
		updated := markdown.AppendToSection(baseContent, pr.Section, bullet)
		_, werr := r.Store.WritePage(ctx, schema.WriteRequest{
			Scope:           scope,
			Slug:            slug,
			Content:         updated,
			ExpectedVersion: expectedVer,
			ChangeSource:    "dream",
			DreamRunID:      dreamRunID,
			ActorUserID:     "dream",
			Summary:         "dream promotion",
		})
		if werr == nil {
			return true, ""
		}
		var cf *schema.ConflictError
		if errors.As(werr, &cf) {
			continue
		}
		return false, werr.Error()
	}
	return false, "version conflict after retries"
}

func loadOptionalPage(ctx context.Context, store *pgstore.Store, scope schema.Scope, slug string) (body, version string) {
	p, err := store.GetPage(ctx, scope, slug, false)
	if err != nil {
		return "", ""
	}
	return p.BodyMD, p.Version
}

func shortID(id string) string {
	if len(id) <= 6 {
		return id
	}
	return id[len(id)-6:]
}

func startLeaseHeartbeat(ctx context.Context, interval time.Duration, fn func()) func() {
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-ticker.C:
				fn()
			}
		}
	}()
	return func() {
		close(done)
	}
}

func ParsePlanJSON(raw string) (Plan, error) {
	trimmed := strings.TrimSpace(raw)
	if idx := strings.Index(trimmed, "{"); idx > 0 {
		trimmed = trimmed[idx:]
	}
	if idx := strings.LastIndex(trimmed, "}"); idx >= 0 && idx < len(trimmed)-1 {
		trimmed = trimmed[:idx+1]
	}
	var plan Plan
	if err := json.Unmarshal([]byte(trimmed), &plan); err != nil {
		return Plan{}, err
	}
	return plan, nil
}

func renderRunMarkdown(day time.Time, runID, model, summary string, inputs []string, promoted []Promotion, review []ReviewCandidate, warnings []string) string {
	var b strings.Builder
	d := day.UTC().Format("2006-01-02")
	fmt.Fprintf(&b, "---\ntitle: Dream %s\ntype: dream_run\ndate: %s\ndream_run_id: %s\n---\n\n# Dream %s\n\n", d, d, runID, d)
	if model != "" {
		fmt.Fprintf(&b, "- Model: `%s`\n", model)
	}
	if summary != "" {
		fmt.Fprintf(&b, "- Summary: %s\n", strings.TrimSpace(summary))
	}
	fmt.Fprintf(&b, "- Sources processed: %d\n- Promotions applied: %d\n- Review items: %d\n\n", len(inputs), len(promoted), len(review))
	if len(promoted) > 0 {
		b.WriteString("## Promotions\n\n")
		for _, p := range promoted {
			fmt.Fprintf(&b, "- [[%s]] / %s: %s\n", p.TargetSlug, p.Section, strings.TrimPrefix(strings.TrimSpace(p.Bullet), "- "))
		}
		b.WriteByte('\n')
	}
	if len(warnings) > 0 {
		b.WriteString("## Warnings\n\n")
		for _, w := range warnings {
			fmt.Fprintf(&b, "- %s\n", w)
		}
		b.WriteByte('\n')
	}
	return b.String()
}

func renderReviewMarkdown(day time.Time, runID string, review []ReviewCandidate) string {
	var b strings.Builder
	d := day.UTC().Format("2006-01-02")
	fmt.Fprintf(&b, "---\ntitle: Dream Review %s\ntype: dream_review\ndate: %s\ndream_run_id: %s\n---\n\n# Dream Review %s\n\n## Candidates\n\n", d, d, runID, d)
	for _, r := range review {
		fmt.Fprintf(&b, "- %s — %s\n", strings.TrimSpace(r.Candidate), strings.TrimSpace(r.Reason))
	}
	return b.String()
}
