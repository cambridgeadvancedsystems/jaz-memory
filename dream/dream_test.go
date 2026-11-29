package dream_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/dream"
	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

type stubConsolidator struct {
	plan dream.Plan
}

func (s stubConsolidator) Consolidate(_ context.Context, _ dream.ConsolidationInput) (dream.Plan, string, error) {
	return s.plan, "stub-model", nil
}

func openTempPG(t *testing.T) *pgstore.Store {
	t.Helper()
	var initdb, pgCtl string
	for _, dir := range []string{"/opt/homebrew/opt/postgresql@17/bin", "/opt/homebrew/opt/postgresql@16/bin", "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin"} {
		if initdb == "" {
			if _, err := os.Stat(filepath.Join(dir, "initdb")); err == nil {
				initdb = filepath.Join(dir, "initdb")
			}
		}
		if pgCtl == "" {
			if _, err := os.Stat(filepath.Join(dir, "pg_ctl")); err == nil {
				pgCtl = filepath.Join(dir, "pg_ctl")
			}
		}
	}
	if initdb == "" || pgCtl == "" {
		t.Skip("postgres not installed")
	}
	tmpDir := t.TempDir()
	dataDir := filepath.Join(tmpDir, "pgdata")
	sockDir := filepath.Join(tmpDir, "sock")
	_ = os.MkdirAll(sockDir, 0o700)
	if out, err := exec.Command(initdb, "-D", dataDir, "-U", "postgres", "--auth=trust", "--no-locale", "--encoding=UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, out)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	logFile := filepath.Join(tmpDir, "pg.log")
	if out, err := exec.Command(pgCtl, "-D", dataDir, "-l", logFile, "-o", fmt.Sprintf("-p %d -k %s -h 127.0.0.1 -F", port, sockDir), "-w", "start").CombinedOutput(); err != nil {
		t.Fatalf("pg_ctl start: %v\n%s", err, out)
	}
	t.Cleanup(func() { _ = exec.Command(pgCtl, "-D", dataDir, "-m", "immediate", "stop").Run() })

	ctx := context.Background()
	st, err := pgstore.Open(ctx, fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", port))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := pgstore.Migrate(ctx, st.Pool()); err != nil {
		st.Close()
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestDreamConsolidationAndFullRollback(t *testing.T) {
	st := openTempPG(t)
	ctx := context.Background()
	sc := schema.Scope{OrgID: "org-1", ScopeType: schema.ScopeUser, ScopeID: "u-1"}

	// Seed baseline canonical page and pending ingested source.
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:   sc,
		Slug:    "projects/core",
		Content: "# Core\n\n## Current\n- Initial state\n",
	}); err != nil {
		t.Fatalf("seed project: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:         sc,
		Slug:          "sources/email/2026/11/29/update",
		Content:       "Re: Core roadmap\nDecided to launch on Postgres.",
		ChangeSource:  "ingest",
		EnqueueIngest: true,
		Provider:      "gmail",
		ExternalKey:   "msg-1",
	}); err != nil {
		t.Fatalf("seed source: %v", err)
	}

	runner := &dream.Runner{
		Store: st,
		Consolidator: stubConsolidator{
			plan: dream.Plan{
				Summary:   "Consolidated Postgres launch decision.",
				LongTerm:  "# Long Term Memory\n- Prefers pure Postgres architecture.\n",
				ShortTerm: "# Short Term Memory\n- Launching Core on Postgres.\n",
				Promotions: []dream.Promotion{
					{
						TargetSlug:  "projects/core",
						Section:     "Current",
						Bullet:      "- Decided to launch on Postgres. [Source: [[sources/email/2026/11/29/update]], 2026-11-29]",
						SourceSlugs: []string{"sources/email/2026/11/29/update"},
					},
				},
			},
		},
	}

	run, err := runner.Run(ctx, dream.RunOptions{
		Scope:       sc,
		TriggerKind: "micro",
		Date:        time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("dream run: %v", err)
	}
	if run.Status != "completed" || run.SourcesProcessed != 1 || run.PagesChanged != 3 {
		t.Fatalf("unexpected dream run: %+v", run)
	}
	pending, _ := st.PendingIngestCount(ctx, sc)
	if pending != 0 {
		t.Fatalf("expected 0 pending after settle, got %d", pending)
	}
	proj, err := st.GetPage(ctx, sc, "projects/core", false)
	if err != nil || !strings.Contains(proj.BodyMD, "Decided to launch on Postgres") {
		t.Fatalf("promotion missing: %q err=%v", proj.BodyMD, err)
	}

	// Roll back entire dream run atomically and verify restoration + queue re-opening.
	res, err := st.RollbackDreamRun(ctx, sc.OrgID, run.ID, "u-1")
	if err != nil || res.RevertedPages < 3 || len(res.Conflicts) != 0 || res.AlreadyRolledBack || res.DreamRunID != run.ID {
		t.Fatalf("rollback dream run failed: result=%+v err=%v", res, err)
	}
	projAfter, err := st.GetPage(ctx, sc, "projects/core", false)
	if err != nil || strings.Contains(projAfter.BodyMD, "Decided to launch on Postgres") {
		t.Fatalf("expected project rollback to remove promoted bullet, got %q", projAfter.BodyMD)
	}
	pendingAfter, _ := st.PendingIngestCount(ctx, sc)
	if pendingAfter != 1 {
		t.Fatalf("expected source re-queued after dream rollback, got %d", pendingAfter)
	}
}
