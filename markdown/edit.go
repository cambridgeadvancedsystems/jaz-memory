package markdown

import (
	"fmt"
	"strings"
	"time"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

// ApplySurgicalEdit replaces oldText with newText only when oldText matches
// exactly once inside content, preventing ambiguous edits.
func ApplySurgicalEdit(content, oldText, newText string) (string, error) {
	if oldText == "" {
		return "", fmt.Errorf("%w: old_text must be non-empty", schema.ErrEditMismatch)
	}
	count := strings.Count(content, oldText)
	if count == 0 {
		return "", fmt.Errorf("%w: old_text not found", schema.ErrEditMismatch)
	}
	if count > 1 {
		return "", fmt.Errorf("%w: old_text matched %d times; provide more surrounding context", schema.ErrEditMismatch, count)
	}
	return strings.Replace(content, oldText, newText, 1), nil
}

// RenderDailySkeleton builds the standard daily log page template.
func RenderDailySkeleton(day time.Time) string {
	d := day.Format("2006-01-02")
	return fmt.Sprintf("---\ndate: %s\ntitle: Daily %s\ntype: daily\n---\n\n# Daily %s\n\n## Notes\n\n## Open Loops\n", d, d, d)
}

// AppendToSection inserts a markdown bullet cleanly at the end of a level-2
// heading (`## <section>`), creating the section if absent.
func AppendToSection(raw, section, bullet string) string {
	section = strings.TrimSpace(section)
	if section == "" {
		section = "Notes"
	}
	bullet = strings.TrimSpace(bullet)
	if !strings.HasPrefix(bullet, "- ") && !strings.HasPrefix(bullet, "* ") {
		bullet = "- " + bullet
	}
	normalized := strings.TrimRight(strings.ReplaceAll(raw, "\r\n", "\n"), "\n")
	if normalized == "" {
		return fmt.Sprintf("## %s\n\n%s\n", section, bullet)
	}

	lines := strings.Split(normalized, "\n")
	targetHeading := "## " + strings.ToLower(section)
	start := -1
	end := len(lines)
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.ToLower(trimmed) == targetHeading {
			start = i
			continue
		}
		if start >= 0 && i > start && strings.HasPrefix(trimmed, "## ") {
			end = i
			break
		}
	}
	if start < 0 {
		return normalized + "\n\n## " + section + "\n\n" + bullet + "\n"
	}

	insertAt := end
	for insertAt > start+1 && strings.TrimSpace(lines[insertAt-1]) == "" {
		insertAt--
	}
	out := make([]string, 0, len(lines)+2)
	out = append(out, lines[:insertAt]...)
	if insertAt == start+1 {
		out = append(out, "")
	}
	out = append(out, bullet)
	if insertAt < len(lines) {
		out = append(out, "")
		out = append(out, lines[insertAt:]...)
	}
	return strings.TrimRight(strings.Join(out, "\n"), "\n") + "\n"
}
