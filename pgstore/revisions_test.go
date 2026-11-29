package pgstore_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

func TestRollbackDreamRunCleanAndIdempotent(t *testing.T) {
	st := startTestPostgres(t)
	ctx := context.Background()
	sc := schema.Scope{
		OrgID:     "org-rollback-clean",
		ScopeType: schema.ScopeUser,
		ScopeID:   "u-1",
	}

	// Seed existing pages and a queued source.
	origCore, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "projects/core",
		Content:      "# Core\n\n- Initial baseline\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	})
	if err != nil {
		t.Fatalf("seed projects/core: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "companies/acme",
		Content:      "# Acme\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	}); err != nil {
		t.Fatalf("seed companies/acme: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "people/alice",
		Content:      "---\ntitle: Alice\nrelations:\n  - target: companies/acme\n    type: works_at\n---\n\n# Alice\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	}); err != nil {
		t.Fatalf("seed people/alice: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:         sc,
		Slug:          "sources/email/2026/11/29/note",
		Content:       "Core now targets Postgres 17.",
		ChangeSource:  "ingest",
		EnqueueIngest: true,
		Provider:      "gmail",
		ExternalKey:   "msg-clean-1",
	}); err != nil {
		t.Fatalf("seed source: %v", err)
	}

	run, err := st.StartDreamRun(ctx, sc, "manual", "test-model")
	if err != nil {
		t.Fatalf("start dream run: %v", err)
	}
	if _, err := st.LeasePendingSources(ctx, sc, run.ID, 10, time.Minute); err != nil {
		t.Fatalf("lease pending sources: %v", err)
	}

	// Attempting rollback while run is still active must fail with ErrDreamActive.
	if _, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1"); !errors.Is(err, schema.ErrDreamActive) {
		t.Fatalf("expected ErrDreamActive while running, got %v", err)
	}

	// Dream updates projects/core twice in the same run, creates people/carol and a dream report.
	dreamCore1, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/core",
		Content:         "# Core\n\n- Initial baseline\n- Dream update 1\n",
		ExpectedVersion: origCore.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	})
	if err != nil {
		t.Fatalf("dream update 1: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/core",
		Content:         "# Core\n\n- Initial baseline\n- Dream update 1\n- Dream update 2\n",
		ExpectedVersion: dreamCore1.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	}); err != nil {
		t.Fatalf("dream update 2: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "people/carol",
		Content:      "# Carol\n\n- Created by dream\n",
		ChangeSource: "dream",
		DreamRunID:   run.ID,
		ActorUserID:  "dream",
	}); err != nil {
		t.Fatalf("dream create people/carol: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "dreams/runs/2026-11-29-clean",
		Content:      "# Dream Run\n",
		ChangeSource: "dream",
		DreamRunID:   run.ID,
		ActorUserID:  "dream",
	}); err != nil {
		t.Fatalf("dream create run report: %v", err)
	}
	if affected, err := st.InvalidateEdge(ctx, sc, "people/alice", "companies/acme", "works_at", time.Now().UTC(), &origCore.ID); err != nil || affected != 1 {
		t.Fatalf("invalidate edge: affected=%d err=%v", affected, err)
	}
	if err := st.AddTypedEdge(ctx, sc, "projects/core", "companies/acme", "contradicts", "dream", schema.EpistemicInference, nil, nil, "dream contradiction"); err != nil {
		t.Fatalf("add dream contradiction edge: %v", err)
	}
	if err := st.SettleSources(ctx, sc.OrgID, run.ID, []string{"sources/email/2026/11/29/note"}, nil); err != nil {
		t.Fatalf("settle sources: %v", err)
	}
	if err := st.FinishDreamRun(ctx, sc.OrgID, run.ID, "completed", "test-model", 1, 3, "dreams/runs/2026-11-29-clean", "", nil); err != nil {
		t.Fatalf("finish dream run: %v", err)
	}

	finishedRun, err := st.GetDreamRun(ctx, sc.OrgID, run.ID)
	if err != nil || finishedRun.FinishedAt == nil {
		t.Fatalf("get finished dream run: %+v err=%v", finishedRun, err)
	}

	// Clean rollback reverts existing page back to pre-dream body and soft-deletes created pages.
	res, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
	if err != nil {
		t.Fatalf("rollback dream run: %v", err)
	}
	if res.DreamRunID != run.ID || res.RevertedPages != 3 || res.AlreadyRolledBack || len(res.Conflicts) != 0 {
		t.Fatalf("unexpected rollback result: %+v", res)
	}

	coreAfter, err := st.GetPage(ctx, sc, "projects/core", false)
	if err != nil {
		t.Fatalf("get projects/core after rollback: %v", err)
	}
	if coreAfter.Version != origCore.Version || coreAfter.BodyMD != origCore.BodyMD {
		t.Fatalf("expected projects/core restored to %q, got %q", origCore.BodyMD, coreAfter.BodyMD)
	}
	if _, err := st.GetPage(ctx, sc, "people/carol", false); !errors.Is(err, schema.ErrNotFound) {
		t.Fatalf("expected people/carol soft-deleted, got err=%v", err)
	}
	if _, err := st.GetPage(ctx, sc, "dreams/runs/2026-11-29-clean", false); !errors.Is(err, schema.ErrNotFound) {
		t.Fatalf("expected dream run report soft-deleted, got err=%v", err)
	}
	pending, err := st.PendingIngestCount(ctx, sc)
	if err != nil || pending != 1 {
		t.Fatalf("expected source re-opened to pending, got pending=%d err=%v", pending, err)
	}

	// Dream contradiction edge removed and relationship edge restored.
	for _, lnk := range coreAfter.Links {
		if lnk.Source == "dream" && lnk.Type == "contradicts" {
			t.Fatalf("expected dream contradiction edge removed, got %+v", coreAfter.Links)
		}
	}
	aliceAfter, err := st.GetPage(ctx, sc, "people/alice", false)
	if err != nil {
		t.Fatalf("get people/alice after rollback: %v", err)
	}
	hasWorksAt := false
	for _, lnk := range aliceAfter.Links {
		if lnk.Slug == "companies/acme" && lnk.Type == "works_at" && !lnk.Historical {
			hasWorksAt = true
		}
	}
	if !hasWorksAt {
		t.Fatalf("expected invalidated works_at edge restored, got %+v", aliceAfter.Links)
	}

	rolledRun, err := st.GetDreamRun(ctx, sc.OrgID, run.ID)
	if err != nil || rolledRun.Status != "rolled_back" {
		t.Fatalf("expected rolled_back status, got %+v err=%v", rolledRun, err)
	}
	if rolledRun.FinishedAt == nil || !rolledRun.FinishedAt.Equal(*finishedRun.FinishedAt) {
		t.Fatalf("expected original finished_at preserved, before=%v after=%v", finishedRun.FinishedAt, rolledRun.FinishedAt)
	}

	// Edit projects/core AFTER rollback, then call RollbackDreamRun again: must be an idempotent no-op.
	postRollback, err := st.EditPage(ctx, schema.EditRequest{
		Scope:           sc,
		Slug:            "projects/core",
		OldText:         "- Initial baseline",
		NewText:         "- Initial baseline\n- Post-rollback user edit",
		ExpectedVersion: coreAfter.Version,
		ChangeSource:    "user",
		ActorUserID:     "u-1",
	})
	if err != nil {
		t.Fatalf("post-rollback edit: %v", err)
	}
	revsBefore, err := st.ListRevisions(ctx, sc, "projects/core", 20)
	if err != nil {
		t.Fatalf("list revisions before re-rollback: %v", err)
	}

	secondRes, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
	if err != nil {
		t.Fatalf("second rollback: %v", err)
	}
	if secondRes.DreamRunID != run.ID || secondRes.RevertedPages != 0 || !secondRes.AlreadyRolledBack || len(secondRes.Conflicts) != 0 {
		t.Fatalf("expected idempotent no-op on re-rollback, got %+v", secondRes)
	}

	coreAfterSecond, err := st.GetPage(ctx, sc, "projects/core", false)
	if err != nil {
		t.Fatalf("get projects/core after second rollback: %v", err)
	}
	if coreAfterSecond.Version != postRollback.Version || !strings.Contains(coreAfterSecond.BodyMD, "Post-rollback user edit") {
		t.Fatalf("re-rollback clobbered post-rollback edit: %q", coreAfterSecond.BodyMD)
	}
	revsAfter, err := st.ListRevisions(ctx, sc, "projects/core", 20)
	if err != nil || len(revsAfter) != len(revsBefore) {
		t.Fatalf("re-rollback should not create revisions: before=%d after=%d err=%v", len(revsBefore), len(revsAfter), err)
	}

	// Nonexistent dream run returns ErrNotFound.
	if _, err := st.RollbackDreamRun(ctx, sc.OrgID, "drm_missing", "u-1"); !errors.Is(err, schema.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing dream run, got %v", err)
	}
}

func TestRollbackDreamRunPreservesPostDreamEdits(t *testing.T) {
	st := startTestPostgres(t)
	ctx := context.Background()
	sc := schema.Scope{
		OrgID:     "org-rollback-guard",
		ScopeType: schema.ScopeUser,
		ScopeID:   "u-1",
	}

	// Seed two existing pages and a target company for bi-temporal edge checks.
	origUnchanged, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "projects/unchanged",
		Content:      "# Unchanged\n\n- Pre-dream state\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	})
	if err != nil {
		t.Fatalf("seed unchanged: %v", err)
	}
	origEdited, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "projects/edited",
		Content:      "# Edited\n\n- Pre-dream state\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	})
	if err != nil {
		t.Fatalf("seed edited: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "companies/vendor-a",
		Content:      "# Vendor A\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	}); err != nil {
		t.Fatalf("seed vendor-a: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "companies/vendor-b",
		Content:      "# Vendor B\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	}); err != nil {
		t.Fatalf("seed vendor-b: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "people/observer",
		Content:      "---\ntitle: Observer\nrelations:\n  - target: companies/vendor-a\n    type: works_at\n  - target: companies/vendor-b\n    type: works_at\n---\n\n# Observer\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	}); err != nil {
		t.Fatalf("seed observer: %v", err)
	}

	run, err := st.StartDreamRun(ctx, sc, "nightly", "test-model")
	if err != nil {
		t.Fatalf("start dream run: %v", err)
	}

	// Dream updates two existing pages and creates two new pages.
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/unchanged",
		Content:         "# Unchanged\n\n- Pre-dream state\n- Dream note\n",
		ExpectedVersion: origUnchanged.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	}); err != nil {
		t.Fatalf("dream update unchanged: %v", err)
	}
	dreamEdited, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/edited",
		Content:         "# Edited\n\n- Pre-dream state\n- Dream note\n",
		ExpectedVersion: origEdited.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	})
	if err != nil {
		t.Fatalf("dream update edited: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "people/created-unchanged",
		Content:      "# Created Unchanged\n\n- Temporary dream entity\n",
		ChangeSource: "dream",
		DreamRunID:   run.ID,
		ActorUserID:  "dream",
	}); err != nil {
		t.Fatalf("dream create unchanged: %v", err)
	}
	dreamCreatedEdited, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "people/created-edited",
		Content:      "# Created Edited\n\n- Dream bio\n",
		ChangeSource: "dream",
		DreamRunID:   run.ID,
		ActorUserID:  "dream",
	})
	if err != nil {
		t.Fatalf("dream create edited: %v", err)
	}

	if affected, err := st.InvalidateEdge(ctx, sc, "people/observer", "companies/vendor-a", "works_at", time.Now().UTC(), &origUnchanged.ID); err != nil || affected != 1 {
		t.Fatalf("invalidate vendor-a edge: affected=%d err=%v", affected, err)
	}
	if affected, err := st.InvalidateEdge(ctx, sc, "people/observer", "companies/vendor-b", "works_at", time.Now().UTC(), &origEdited.ID); err != nil || affected != 1 {
		t.Fatalf("invalidate vendor-b edge: affected=%d err=%v", affected, err)
	}

	if err := st.FinishDreamRun(ctx, sc.OrgID, run.ID, "completed", "test-model", 0, 4, "", "", nil); err != nil {
		t.Fatalf("finish dream run: %v", err)
	}

	// After the dream run completes, user/agent modifies BOTH an existing dream-updated page
	// and a newly dream-created page.
	userEditedExisting, err := st.EditPage(ctx, schema.EditRequest{
		Scope:           sc,
		Slug:            "projects/edited",
		OldText:         "- Dream note",
		NewText:         "- Dream note\n- User follow-up decision",
		ExpectedVersion: dreamEdited.Version,
		ChangeSource:    "user",
		ActorUserID:     "u-1",
	})
	if err != nil {
		t.Fatalf("post-dream edit existing: %v", err)
	}
	userEditedCreated, err := st.EditPage(ctx, schema.EditRequest{
		Scope:           sc,
		Slug:            "people/created-edited",
		OldText:         "- Dream bio",
		NewText:         "- Dream bio\n- Verified unique phonebook note quartz991",
		ExpectedVersion: dreamCreatedEdited.Version,
		ChangeSource:    "agent",
		ActorUserID:     "u-1",
	})
	if err != nil {
		t.Fatalf("post-dream edit created: %v", err)
	}

	// Rollback must revert only the two unchanged pages and preserve both post-dream edited pages.
	res, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
	if err != nil {
		t.Fatalf("rollback dream run: %v", err)
	}
	if res.DreamRunID != run.ID || res.RevertedPages != 2 || res.AlreadyRolledBack {
		t.Fatalf("unexpected rollback counts: %+v", res)
	}
	if len(res.Conflicts) != 2 {
		t.Fatalf("expected 2 conflicts, got %+v", res.Conflicts)
	}

	// Conflicts are returned in deterministic sorted path order.
	wantConflicts := []schema.RollbackConflict{
		{
			Path:            "people/created-edited",
			ExpectedVersion: dreamCreatedEdited.Version,
			CurrentVersion:  userEditedCreated.Version,
			Reason:          "page was modified after dream run",
		},
		{
			Path:            "projects/edited",
			ExpectedVersion: dreamEdited.Version,
			CurrentVersion:  userEditedExisting.Version,
			Reason:          "page was modified after dream run",
		},
	}
	for i, want := range wantConflicts {
		got := res.Conflicts[i]
		if got != want {
			t.Fatalf("conflict[%d] mismatch:\n got: %+v\nwant: %+v", i, got, want)
		}
	}

	// Unchanged existing page reverted cleanly.
	unchangedAfter, err := st.GetPage(ctx, sc, "projects/unchanged", false)
	if err != nil {
		t.Fatalf("get projects/unchanged: %v", err)
	}
	if unchangedAfter.Version != origUnchanged.Version || unchangedAfter.BodyMD != origUnchanged.BodyMD {
		t.Fatalf("expected projects/unchanged reverted, got %q", unchangedAfter.BodyMD)
	}

	// Edge invalidated by reverted page was restored, while edge invalidated by preserved conflicted page stayed invalidated.
	observerAfter, err := st.GetPage(ctx, sc, "people/observer", false)
	if err != nil {
		t.Fatalf("get people/observer: %v", err)
	}
	vendorAActive := false
	vendorBActive := false
	for _, lnk := range observerAfter.Links {
		if lnk.Slug == "companies/vendor-a" && lnk.Type == "works_at" && !lnk.Historical {
			vendorAActive = true
		}
		if lnk.Slug == "companies/vendor-b" && lnk.Type == "works_at" && !lnk.Historical {
			vendorBActive = true
		}
	}
	if !vendorAActive {
		t.Fatalf("expected edge invalidated by reverted page to be restored: %+v", observerAfter.Links)
	}
	if vendorBActive {
		t.Fatalf("expected edge invalidated by preserved conflicted page to remain invalidated: %+v", observerAfter.Links)
	}

	// Unchanged dream-created page was soft-deleted.
	if _, err := st.GetPage(ctx, sc, "people/created-unchanged", false); !errors.Is(err, schema.ErrNotFound) {
		t.Fatalf("expected people/created-unchanged soft-deleted, got err=%v", err)
	}

	// Edited existing page was preserved untouched.
	editedAfter, err := st.GetPage(ctx, sc, "projects/edited", false)
	if err != nil {
		t.Fatalf("get projects/edited: %v", err)
	}
	if editedAfter.Version != userEditedExisting.Version || !strings.Contains(editedAfter.BodyMD, "User follow-up decision") {
		t.Fatalf("projects/edited post-dream edit was clobbered: %q", editedAfter.BodyMD)
	}

	// Edited dream-created page was NOT deleted and remains readable and searchable.
	createdEditedAfter, err := st.GetPage(ctx, sc, "people/created-edited", false)
	if err != nil {
		t.Fatalf("get people/created-edited: %v", err)
	}
	if createdEditedAfter.Version != userEditedCreated.Version || !strings.Contains(createdEditedAfter.BodyMD, "quartz991") {
		t.Fatalf("people/created-edited post-dream edit was lost: %q", createdEditedAfter.BodyMD)
	}
	searchResp, err := st.Search(ctx, schema.SearchOptions{
		Scopes: []schema.Scope{sc},
		Query:  "quartz991",
	})
	if err != nil || len(searchResp.Hits) == 0 || searchResp.Hits[0].Slug != "people/created-edited" {
		t.Fatalf("expected preserved dream-created page to remain indexed/searchable, got %+v err=%v", searchResp, err)
	}

	// Re-rolling back the partially-conflicted run is idempotent and does not touch preserved pages.
	secondRes, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
	if err != nil {
		t.Fatalf("second rollback after partial conflict: %v", err)
	}
	if secondRes.DreamRunID != run.ID || secondRes.RevertedPages != 0 || !secondRes.AlreadyRolledBack || len(secondRes.Conflicts) != 0 {
		t.Fatalf("expected idempotent no-op after partial rollback, got %+v", secondRes)
	}
}

func TestRollbackDreamRunDetectsInterleavedEditDuringRun(t *testing.T) {
	st := startTestPostgres(t)
	ctx := context.Background()
	sc := schema.Scope{
		OrgID:     "org-rollback-interleaved",
		ScopeType: schema.ScopeUser,
		ScopeID:   "u-1",
	}

	orig, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "projects/interleaved",
		Content:      "# Interleaved\n\n- Original\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	})
	if err != nil {
		t.Fatalf("seed page: %v", err)
	}

	run, err := st.StartDreamRun(ctx, sc, "manual", "test-model")
	if err != nil {
		t.Fatalf("start dream run: %v", err)
	}

	// Dream writes rev 1, user edits concurrently mid-dream, dream writes rev 2 on top.
	dream1, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/interleaved",
		Content:         "# Interleaved\n\n- Original\n- Dream 1\n",
		ExpectedVersion: orig.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	})
	if err != nil {
		t.Fatalf("dream rev 1: %v", err)
	}
	midUser, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/interleaved",
		Content:         "# Interleaved\n\n- Original\n- Dream 1\n- Crucial user mid-dream edit\n",
		ExpectedVersion: dream1.Version,
		ChangeSource:    "user",
		ActorUserID:     "u-1",
	})
	if err != nil {
		t.Fatalf("mid-dream user edit: %v", err)
	}
	dream2, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/interleaved",
		Content:         "# Interleaved\n\n- Original\n- Dream 1\n- Crucial user mid-dream edit\n- Dream 2\n",
		ExpectedVersion: midUser.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	})
	if err != nil {
		t.Fatalf("dream rev 2: %v", err)
	}
	if err := st.FinishDreamRun(ctx, sc.OrgID, run.ID, "completed", "test-model", 0, 2, "", "", nil); err != nil {
		t.Fatalf("finish dream run: %v", err)
	}

	res, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
	if err != nil {
		t.Fatalf("rollback dream run: %v", err)
	}
	if res.RevertedPages != 0 || len(res.Conflicts) != 1 {
		t.Fatalf("expected 1 interleaved conflict and 0 reverted, got %+v", res)
	}
	want := schema.RollbackConflict{
		Path:            "projects/interleaved",
		ExpectedVersion: dream2.Version,
		CurrentVersion:  dream2.Version,
		Reason:          "page was modified during dream run",
	}
	if res.Conflicts[0] != want {
		t.Fatalf("conflict mismatch:\n got: %+v\nwant: %+v", res.Conflicts[0], want)
	}

	// Verify user's mid-dream edit was NOT clobbered.
	after, err := st.GetPage(ctx, sc, "projects/interleaved", false)
	if err != nil {
		t.Fatalf("get page after rollback: %v", err)
	}
	if after.Version != dream2.Version || !strings.Contains(after.BodyMD, "Crucial user mid-dream edit") {
		t.Fatalf("mid-dream user edit was lost: %q", after.BodyMD)
	}
}

func TestRollbackDreamRunConcurrentIdempotencyAndDeletedConflict(t *testing.T) {
	st := startTestPostgres(t)
	ctx := context.Background()
	sc := schema.Scope{
		OrgID:     "org-rollback-concurrent",
		ScopeType: schema.ScopeUser,
		ScopeID:   "u-1",
	}

	orig, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "projects/concurrent",
		Content:      "# Concurrent\n\n- Original\n",
		ChangeSource: "user",
		ActorUserID:  "u-1",
	})
	if err != nil {
		t.Fatalf("seed page: %v", err)
	}

	run, err := st.StartDreamRun(ctx, sc, "manual", "test-model")
	if err != nil {
		t.Fatalf("start dream run: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/concurrent",
		Content:         "# Concurrent\n\n- Original\n- Dream bullet\n",
		ExpectedVersion: orig.Version,
		ChangeSource:    "dream",
		DreamRunID:      run.ID,
		ActorUserID:     "dream",
	}); err != nil {
		t.Fatalf("dream update: %v", err)
	}
	dreamDeleted, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:        sc,
		Slug:         "people/deleted-after",
		Content:      "# Deleted After\n",
		ChangeSource: "dream",
		DreamRunID:   run.ID,
		ActorUserID:  "dream",
	})
	if err != nil {
		t.Fatalf("dream create: %v", err)
	}
	if err := st.FinishDreamRun(ctx, sc.OrgID, run.ID, "completed", "test-model", 0, 2, "", "", nil); err != nil {
		t.Fatalf("finish dream run: %v", err)
	}

	// Simulate a page deleted after the dream run: rollback must report a conflict and not resurrect it.
	if _, err := st.Pool().Exec(ctx, `UPDATE memory_pages SET deleted_at = now() WHERE id = $1`, dreamDeleted.ID); err != nil {
		t.Fatalf("soft-delete page after dream: %v", err)
	}

	// Launch two concurrent rollbacks of the same dream run.
	results := make([]schema.RollbackResult, 2)
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
		}(i)
	}
	wg.Wait()

	for i, rerr := range errs {
		if rerr != nil {
			t.Fatalf("concurrent rollback %d failed: %v", i, rerr)
		}
	}

	var applied, already int
	for _, r := range results {
		if r.AlreadyRolledBack {
			already++
			if r.RevertedPages != 0 || len(r.Conflicts) != 0 {
				t.Fatalf("already-rolled-back caller should report 0 changes/conflicts: %+v", r)
			}
			continue
		}
		applied++
		if r.RevertedPages != 1 || len(r.Conflicts) != 1 {
			t.Fatalf("applying caller mismatch: %+v", r)
		}
		wantConflict := schema.RollbackConflict{
			Path:            "people/deleted-after",
			ExpectedVersion: dreamDeleted.Version,
			CurrentVersion:  "",
			Reason:          "page was deleted after dream run",
		}
		if r.Conflicts[0] != wantConflict {
			t.Fatalf("deleted-after conflict mismatch:\n got: %+v\nwant: %+v", r.Conflicts[0], wantConflict)
		}
	}
	if applied != 1 || already != 1 {
		t.Fatalf("expected exactly 1 applied and 1 already_rolled_back, got results=%+v", results)
	}

	if _, err := st.GetPage(ctx, sc, "people/deleted-after", false); !errors.Is(err, schema.ErrNotFound) {
		t.Fatalf("expected deleted-after page to stay deleted, got err=%v", err)
	}
}
