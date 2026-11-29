package mcp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/cambridgeadvancedsystems/jaz-memory/mcp"
	"github.com/cambridgeadvancedsystems/jaz-memory/pgstore"
	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

func openTempStore(t *testing.T) *pgstore.Store {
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
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("port: %v", err)
	}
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

func TestSevenMCPToolsAndReadOnlyEnforcement(t *testing.T) {
	st := openTempStore(t)
	d := &mcp.Dispatcher{Store: st}
	ctx := context.Background()

	userScope := schema.Scope{OrgID: "org-1", ScopeType: schema.ScopeUser, ScopeID: "u-1"}
	actor := mcp.ActorContext{
		OrgID:        "org-1",
		UserID:       "u-1",
		DefaultScope: userScope,
		ReadScopes:   []schema.Scope{userScope},
		WriteScopes:  []schema.Scope{userScope},
	}

	if len(mcp.ToolSpecs(false)) != 7 {
		t.Fatalf("expected 7 MCP tools, got %d", len(mcp.ToolSpecs(false)))
	}
	if len(mcp.ToolSpecs(true)) != 4 {
		t.Fatalf("expected 4 read-only MCP tools, got %d", len(mcp.ToolSpecs(true)))
	}

	// 1. memory_write_page
	res, err := d.Call(ctx, actor, mcp.ToolWritePage, json.RawMessage(`{"path":"projects/apollo","content":"# Apollo\n\n- Code: INV-9944\n"}`))
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	page := res.(schema.Page)

	// 2. memory_edit_page
	if _, err := d.Call(ctx, actor, mcp.ToolEditPage, json.RawMessage(fmt.Sprintf(`{"path":"projects/apollo","old_text":"INV-9944","new_text":"INV-9955","expected_version":%q}`, page.Version))); err != nil {
		t.Fatalf("edit: %v", err)
	}

	// 3. memory_append_daily
	if _, err := d.Call(ctx, actor, mcp.ToolAppendDaily, json.RawMessage(`{"section":"Notes","bullet":"Reviewed Apollo INV-9955"}`)); err != nil {
		t.Fatalf("append_daily: %v", err)
	}

	// 4. memory_get_page
	got, err := d.Call(ctx, actor, mcp.ToolGetPage, json.RawMessage(`{"path":"projects/apollo"}`))
	if err != nil {
		t.Fatalf("get_page: %v", err)
	}
	if got.(schema.Page).Slug != "projects/apollo" {
		t.Fatalf("unexpected slug: %+v", got)
	}

	// 5. memory_list
	listed, err := d.Call(ctx, actor, mcp.ToolList, json.RawMessage(`{"prefix":"projects/"}`))
	if err != nil || listed.(map[string]any)["count"].(int) != 1 {
		t.Fatalf("list failed: %+v err=%v", listed, err)
	}

	// 6. memory_grep
	grepped, err := d.Call(ctx, actor, mcp.ToolGrep, json.RawMessage(`{"pattern":"INV-9955","prefix":"projects/"}`))
	if err != nil || grepped.(map[string]any)["count"].(int) != 1 {
		t.Fatalf("grep failed: %+v err=%v", grepped, err)
	}

	// 7. memory_search
	searched, err := d.Call(ctx, actor, mcp.ToolSearch, json.RawMessage(`{"query":"Apollo INV-9955"}`))
	if err != nil || len(searched.(schema.SearchResponse).Hits) == 0 {
		t.Fatalf("search failed: %+v err=%v", searched, err)
	}

	// Viewer read-only enforcement
	viewer := actor
	viewer.ReadOnly = true
	if _, err := d.Call(ctx, viewer, mcp.ToolWritePage, json.RawMessage(`{"path":"notes/x","content":"x"}`)); !errors.Is(err, schema.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for viewer write, got %v", err)
	}
}
