package pgstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

func findPgBin(name string) string {
	for _, dir := range []string{"/opt/homebrew/opt/postgresql@17/bin", "/opt/homebrew/opt/postgresql@16/bin", "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin"} {
		candidate := filepath.Join(dir, name)
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	p, _ := exec.LookPath(name)
	return p
}

func startTestPostgres(t *testing.T) *pgstore.Store {
	t.Helper()
	ctx := context.Background()
	if dsn := strings.TrimSpace(os.Getenv("TEST_POSTGRES_DSN")); dsn != "" {
		st, err := pgstore.Open(ctx, dsn)
		if err != nil {
			t.Fatalf("open postgres: %v", err)
		}
		if err := pgstore.Migrate(ctx, st.Pool()); err != nil {
			t.Fatalf("migrate postgres: %v", err)
		}
		t.Cleanup(st.Close)
		return st
	}

	initdb := findPgBin("initdb")
	pgCtl := findPgBin("pg_ctl")
	if initdb == "" || pgCtl == "" {
		t.Skip("postgres initdb/pg_ctl not installed and TEST_POSTGRES_DSN unset")
	}

	tmpDir := t.TempDir()
	dataDir := filepath.Join(tmpDir, "pgdata")
	sockDir := filepath.Join(tmpDir, "sock")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatalf("mkdir sock: %v", err)
	}
	if out, err := exec.Command(initdb, "-D", dataDir, "-U", "postgres", "--auth=trust", "--no-locale", "--encoding=UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, out)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	logFile := filepath.Join(tmpDir, "postgres.log")
	opts := fmt.Sprintf("-p %d -k %s -h 127.0.0.1 -F", port, sockDir)
	if out, err := exec.Command(pgCtl, "-D", dataDir, "-l", logFile, "-o", opts, "-w", "start").CombinedOutput(); err != nil {
		logBytes, _ := os.ReadFile(logFile)
		t.Fatalf("pg_ctl start: %v\n%s\n%s", err, out, logBytes)
	}
	t.Cleanup(func() {
		_ = exec.Command(pgCtl, "-D", dataDir, "-m", "immediate", "stop").Run()
	})

	dsn := fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", port)
	st, err := pgstore.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open test postgres: %v", err)
	}
	if err := pgstore.Migrate(ctx, st.Pool()); err != nil {
		st.Close()
		t.Fatalf("migrate test postgres: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestWriteCASRevisionsRollbackAndHorizons(t *testing.T) {
	st := startTestPostgres(t)
	ctx := context.Background()
	sc := schema.Scope{OrgID: "org-1", ScopeType: schema.ScopeUser, ScopeID: "u-1"}

	// LONG_TERM must reject non-dream writes.
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:   sc,
		Slug:    schema.SlugLongTerm,
		Content: "# Long Term Memory\n- Unauthorized edit\n",
	}); !errors.Is(err, schema.ErrLongTermLocked) {
		t.Fatalf("expected ErrLongTermLocked, got %v", err)
	}

	// SHORT_TERM must enforce 5,500-char hard limit and soft warning past 4,200 chars.
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:   sc,
		Slug:    schema.SlugShortTerm,
		Content: "# Short Term Memory\n" + strings.Repeat("a", 5600),
	}); !errors.Is(err, schema.ErrHorizonLimit) {
		t.Fatalf("expected ErrHorizonLimit, got %v", err)
	}
	warnPage, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:   sc,
		Slug:    schema.SlugShortTerm,
		Content: "# Short Term Memory\n" + strings.Repeat("a", 4500),
	})
	if err != nil || len(warnPage.Warnings) == 0 {
		t.Fatalf("expected soft warning on 4500-char SHORT_TERM, page=%+v err=%v", warnPage, err)
	}

	// Optimistic CAS check & surgical edit.
	p1, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:   sc,
		Slug:    "projects/atlas",
		Content: "---\ntitle: Atlas\n---\n\n# Atlas\n\n- Budget: 100k\n",
	})
	if err != nil {
		t.Fatalf("write p1: %v", err)
	}
	if _, err := st.WritePage(ctx, schema.WriteRequest{
		Scope:           sc,
		Slug:            "projects/atlas",
		Content:         "# Atlas\n- Stale overwrite\n",
		ExpectedVersion: "deadbeef00000000",
	}); !errors.Is(err, schema.ErrConflict) {
		t.Fatalf("expected ErrConflict, got %v", err)
	}

	p2, err := st.EditPage(ctx, schema.EditRequest{
		Scope:           sc,
		Slug:            "projects/atlas",
		OldText:         "- Budget: 100k",
		NewText:         "- Budget: 250k",
		ExpectedVersion: p1.Version,
	})
	if err != nil || !strings.Contains(p2.BodyMD, "250k") {
		t.Fatalf("edit failed: %v %q", err, p2.BodyMD)
	}

	revs, err := st.ListRevisions(ctx, sc, "projects/atlas", 10)
	if err != nil || len(revs) != 2 {
		t.Fatalf("expected 2 revisions, got %d err=%v", len(revs), err)
	}
	rolled, err := st.RollbackPage(ctx, sc, "projects/atlas", revs[1].ID, "u-1")
	if err != nil || !strings.Contains(rolled.BodyMD, "100k") {
		t.Fatalf("rollback failed: %v %q", err, rolled.BodyMD)
	}
}

func TestConcurrentDailyAppendsAndBiTemporalSearch(t *testing.T) {
	st := startTestPostgres(t)
	ctx := context.Background()
	scUser := schema.Scope{OrgID: "org-1", ScopeType: schema.ScopeUser, ScopeID: "u-1"}
	scOther := schema.Scope{OrgID: "org-1", ScopeType: schema.ScopeUser, ScopeID: "u-2"}

	// 20 concurrent daily appends must lose 0 bullets.
	day := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if _, err := st.AppendDaily(ctx, schema.AppendDailyRequest{
				Scope:   scUser,
				Date:    day,
				Section: "Notes",
				Bullet:  fmt.Sprintf("item-%02d", idx),
			}); err != nil {
				t.Errorf("append %d failed: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()
	daily, err := st.GetPage(ctx, scUser, "daily/2026-11-29", false)
	if err != nil {
		t.Fatalf("get daily: %v", err)
	}
	for i := 0; i < 20; i++ {
		if !strings.Contains(daily.BodyMD, fmt.Sprintf("item-%02d", i)) {
			t.Fatalf("lost concurrent bullet item-%02d", i)
		}
	}

	// Bi-temporal query & ACL scope isolation.
	_, err = st.WritePage(ctx, schema.WriteRequest{Scope: scUser, Slug: "companies/acme", Content: "# Acme\n"})
	if err != nil {
		t.Fatalf("write acme: %v", err)
	}
	_, err = st.WritePage(ctx, schema.WriteRequest{Scope: scUser, Slug: "companies/beta", Content: "# Beta\n"})
	if err != nil {
		t.Fatalf("write beta: %v", err)
	}
	_, err = st.WritePage(ctx, schema.WriteRequest{
		Scope: scUser,
		Slug:  "people/alice",
		Content: `---
title: Alice
relations:
  - target: companies/acme
    type: works_at
    valid_from: "2024-01-01"
    valid_until: "2026-05-01"
  - target: companies/beta
    type: works_at
    valid_from: "2026-05-02"
---

# Alice
Works at [[companies/beta]].
`,
	})
	if err != nil {
		t.Fatalf("write alice: %v", err)
	}

	nowResp, err := st.Search(ctx, schema.SearchOptions{Scopes: []schema.Scope{scUser}, Query: "where does Alice work"})
	if err != nil || len(nowResp.Hits) == 0 || nowResp.Hits[0].Slug != "companies/beta" {
		t.Fatalf("expected active beta, got %+v err=%v", nowResp, err)
	}
	march := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	pastResp, err := st.Search(ctx, schema.SearchOptions{Scopes: []schema.Scope{scUser}, Query: "where did Alice work", PointInTime: &march})
	if err != nil || len(pastResp.Hits) == 0 || pastResp.Hits[0].Slug != "companies/acme" {
		t.Fatalf("expected historical acme, got %+v err=%v", pastResp, err)
	}

	// Cross-user ACL isolation check: u-2 must see 0 hits and abstain.
	otherResp, err := st.Search(ctx, schema.SearchOptions{Scopes: []schema.Scope{scOther}, Query: "Alice Beta"})
	if err != nil || !otherResp.Abstain || len(otherResp.Hits) != 0 {
		t.Fatalf("ACL isolation violation: %+v err=%v", otherResp, err)
	}

	// Streaming tar.zst export -> import roundtrip into scOther.
	var buf bytes.Buffer
	exported, err := st.StreamExportTarZst(ctx, scUser, &buf)
	if err != nil || exported < 4 {
		t.Fatalf("export failed: count=%d err=%v", exported, err)
	}
	imp, err := st.ImportTarZst(ctx, scOther, bytes.NewReader(buf.Bytes()), "u-2")
	if err != nil || imp.Imported != exported {
		t.Fatalf("import roundtrip mismatch: exported=%d imported=%+v err=%v", exported, imp, err)
	}
}
