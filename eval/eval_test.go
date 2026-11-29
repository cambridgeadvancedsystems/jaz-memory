package eval_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/cambridgeadvancedsystems/jaz-memory/eval"
	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

func openEvalPG(t *testing.T) *pgstore.Store {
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
	if out, err := exec.Command(pgCtl, "-D", dataDir, "-l", logFile, "-o", fmt.Sprintf("-p %d -k %s -h 127.0.0.1 -F -c shared_buffers=256MB -c work_mem=32MB", port, sockDir), "-w", "start").CombinedOutput(); err != nil {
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

func TestTier1BenchmarkSuite(t *testing.T) {
	st := openEvalPG(t)
	ctx := context.Background()
	sc := schema.Scope{OrgID: "org-eval", ScopeType: schema.ScopeUser, ScopeID: "u-eval"}

	wikiCount := 120
	emailCount := 400
	if raw := strings.TrimSpace(os.Getenv("JAZ_EVAL_EMAILS")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			emailCount = n
		}
	}
	if raw := strings.TrimSpace(os.Getenv("JAZ_EVAL_WIKI")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 10 {
			wikiCount = n
		}
	}

	report, err := eval.RunTier1ScaleBenchmark(ctx, st, sc, wikiCount, emailCount)
	if err != nil {
		t.Fatalf("tier1 benchmark: %v", err)
	}
	pretty, _ := json.MarshalIndent(report, "", "  ")
	t.Logf("Tier 1 Benchmark Report:\n%s", pretty)

	if report.RecallAt10 < 0.90 {
		t.Fatalf("Recall@10 %.3f below 0.90 gate", report.RecallAt10)
	}
	if report.MRR < 0.80 {
		t.Fatalf("MRR %.3f below 0.80 gate", report.MRR)
	}
	if report.AbstentionPrecision < 0.95 {
		t.Fatalf("AbstentionPrecision %.3f below 0.95 gate", report.AbstentionPrecision)
	}
	if report.ConcurrentLostWrite != 0 {
		t.Fatalf("expected 0 concurrent lost writes, got %d", report.ConcurrentLostWrite)
	}
}

func TestTier3ShadowReplayOptional(t *testing.T) {
	dir := strings.TrimSpace(os.Getenv("JAZ_SHADOW_MEMORY_DIR"))
	if dir == "" {
		t.Skip("JAZ_SHADOW_MEMORY_DIR unset")
	}
	st := openEvalPG(t)
	ctx := context.Background()
	sc := schema.Scope{OrgID: "org-shadow", ScopeType: schema.ScopeUser, ScopeID: "u-shadow"}

	var queries []string
	if raw := strings.TrimSpace(os.Getenv("JAZ_SHADOW_QUERIES")); raw != "" {
		for _, q := range strings.Split(raw, "|") {
			if strings.TrimSpace(q) != "" {
				queries = append(queries, strings.TrimSpace(q))
			}
		}
	} else {
		queries = []string{
			"jaz cloud architecture",
			"shenzhen supplier visits",
			"compaction threshold",
			"github app",
			"staging revision",
		}
	}

	report, err := eval.RunShadowReplay(ctx, st, sc, dir, queries)
	if err != nil {
		t.Fatalf("shadow replay: %v", err)
	}
	pretty, _ := json.MarshalIndent(report, "", "  ")
	t.Logf("Tier 3 Shadow Replay Report:\n%s", pretty)
}
