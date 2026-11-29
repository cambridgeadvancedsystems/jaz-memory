package pgstore

import (
	"archive/tar"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
	"github.com/jackc/pgx/v5"
	"github.com/klauspost/compress/zstd"
)

type ImportReport struct {
	Imported int `json:"imported"`
	Skipped  int `json:"skipped"`
}

// StreamExportTarZst streams a point-in-time consistent Markdown directory tree
// straight from a REPEATABLE READ PostgreSQL cursor into tar+zstd (zero GCS/temp files).
func (s *Store) StreamExportTarZst(ctx context.Context, scope schema.Scope, w io.Writer) (int, error) {
	if !schema.ValidScope(scope) {
		return 0, schema.ErrInvalidScope
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	zw, err := zstd.NewWriter(w)
	if err != nil {
		return 0, err
	}
	tw := tar.NewWriter(zw)

	rows, err := tx.Query(ctx, `
		SELECT slug, body_md, updated_at
		FROM memory_pages
		WHERE org_id = $1 AND scope_type = $2 AND scope_id = $3 AND deleted_at IS NULL
		ORDER BY slug ASC
	`, scope.OrgID, string(scope.ScopeType), scope.ScopeID)
	if err != nil {
		_ = tw.Close()
		_ = zw.Close()
		return 0, err
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		var slug, bodyMD string
		var updatedAt time.Time
		if err := rows.Scan(&slug, &bodyMD, &updatedAt); err != nil {
			_ = tw.Close()
			_ = zw.Close()
			return count, err
		}
		data := []byte(bodyMD)
		hdr := &tar.Header{
			Name:    slug + ".md",
			Mode:    0o644,
			Size:    int64(len(data)),
			ModTime: updatedAt.UTC(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			_ = tw.Close()
			_ = zw.Close()
			return count, err
		}
		if _, err := tw.Write(data); err != nil {
			_ = tw.Close()
			_ = zw.Close()
			return count, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		_ = tw.Close()
		_ = zw.Close()
		return count, err
	}
	if err := tw.Close(); err != nil {
		_ = zw.Close()
		return count, err
	}
	if err := zw.Close(); err != nil {
		return count, err
	}
	return count, nil
}

// ImportTarZst reads a tar.zst Markdown archive into a memory scope with SHA-256 dedup.
func (s *Store) ImportTarZst(ctx context.Context, scope schema.Scope, r io.Reader, actorUserID string) (ImportReport, error) {
	if !schema.ValidScope(scope) {
		return ImportReport{}, schema.ErrInvalidScope
	}
	zr, err := zstd.NewReader(r)
	if err != nil {
		return ImportReport{}, fmt.Errorf("open zstd archive: %w", err)
	}
	defer zr.Close()

	tr := tar.NewReader(zr)
	var report ImportReport
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return report, fmt.Errorf("read tar entry: %w", err)
		}
		if hdr.Typeflag != tar.TypeReg || !strings.HasSuffix(strings.ToLower(hdr.Name), ".md") {
			continue
		}
		if hdr.Size > 16<<20 {
			report.Skipped++
			continue
		}
		slug, err := schema.CleanSlug(hdr.Name)
		if err != nil {
			report.Skipped++
			continue
		}
		raw, err := io.ReadAll(io.LimitReader(tr, 16<<20))
		if err != nil {
			return report, err
		}
		mod := hdr.ModTime.UTC()
		var occurred *time.Time
		if !mod.IsZero() {
			occurred = &mod
		}
		if _, err := s.WritePage(ctx, schema.WriteRequest{
			Scope:            scope,
			Slug:             slug,
			Content:          string(raw),
			ChangeSource:     "import",
			ActorUserID:      actorUserID,
			Summary:          "tar.zst import",
			SourceOccurredAt: occurred,
			AllowLongTerm:    true,
		}); err != nil {
			report.Skipped++
			continue
		}
		report.Imported++
	}
	if report.Imported > 0 {
		_ = s.Analyze(ctx)
	}
	return report, nil
}

// ImportDir ingests a local markdown memory directory (e.g. ~/.jaz/memory) into Postgres
// cleanly and idempotently, preserving file mtimes as fallback source_occurred_at.
func (s *Store) ImportDir(ctx context.Context, scope schema.Scope, rootDir, actorUserID string) (ImportReport, error) {
	if !schema.ValidScope(scope) {
		return ImportReport{}, schema.ErrInvalidScope
	}
	var report ImportReport
	err := filepath.WalkDir(rootDir, func(path string, d os.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if path != rootDir && strings.HasPrefix(d.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".md" {
			return nil
		}
		rel, err := filepath.Rel(rootDir, path)
		if err != nil {
			return err
		}
		slug, err := schema.CleanSlug(filepath.ToSlash(rel))
		if err != nil {
			report.Skipped++
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		mod := info.ModTime().UTC()
		if _, err := s.WritePage(ctx, schema.WriteRequest{
			Scope:            scope,
			Slug:             slug,
			Content:          string(raw),
			ChangeSource:     "import",
			ActorUserID:      actorUserID,
			Summary:          "dir import",
			SourceOccurredAt: &mod,
			AllowLongTerm:    true,
		}); err != nil {
			report.Skipped++
			return nil
		}
		report.Imported++
		return nil
	})
	if err == nil && report.Imported > 0 {
		_ = s.Analyze(ctx)
	}
	return report, err
}

// Analyze updates PostgreSQL planner statistics after bulk imports so GIN and B-tree indexes are chosen immediately.
func (s *Store) Analyze(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, `ANALYZE memory_pages, memory_chunks, memory_aliases, memory_links`)
	return err
}
