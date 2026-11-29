package schema

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"strings"
	"unicode/utf8"
)

func ValidScope(s Scope) bool {
	if strings.TrimSpace(s.OrgID) == "" || strings.TrimSpace(s.ScopeID) == "" {
		return false
	}
	switch s.ScopeType {
	case ScopeUser, ScopeBot, ScopeSpace, ScopeOrg:
		return true
	default:
		return false
	}
}

func CleanSlug(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	s = strings.ReplaceAll(s, "\\", "/")
	s = strings.TrimPrefix(s, "./")
	s = strings.TrimSuffix(s, ".md")
	s = strings.Trim(s, "/")
	if s == "" {
		return "", ErrInvalidSlug
	}
	if strings.EqualFold(s, SlugLongTerm) {
		return SlugLongTerm, nil
	}
	if strings.EqualFold(s, SlugShortTerm) {
		return SlugShortTerm, nil
	}
	cleaned := path.Clean(s)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") || strings.HasPrefix(cleaned, "/") {
		return "", ErrInvalidSlug
	}
	for _, seg := range strings.Split(cleaned, "/") {
		if seg == "" || seg == "." || seg == ".." || strings.HasPrefix(seg, ".") {
			return "", ErrInvalidSlug
		}
	}
	return strings.ToLower(cleaned), nil
}

func LaneFromSlug(slug string) string {
	if slug == SlugLongTerm || slug == SlugShortTerm {
		return "horizon"
	}
	prefix, _, ok := strings.Cut(slug, "/")
	if !ok {
		return "notes"
	}
	switch prefix {
	case "daily", "people", "companies", "projects", "concepts", "notes", "tasks", "inbox", "sources", "dreams":
		return prefix
	default:
		return "notes"
	}
}

func IsCanonicalLane(lane string) bool {
	switch lane {
	case "people", "companies", "projects", "concepts", "notes", "tasks":
		return true
	default:
		return false
	}
}

func DigestVersion(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:8])
}

func DigestFull(content string) string {
	sum := sha256.Sum256([]byte(content))
	return hex.EncodeToString(sum[:])
}

func ValidateHorizonWrite(slug, content string, allowLongTerm bool) ([]string, error) {
	if slug == SlugLongTerm {
		if !allowLongTerm {
			return nil, ErrLongTermLocked
		}
		trimmed := strings.TrimSpace(content)
		if trimmed == "" {
			return nil, fmt.Errorf("%w: LONG_TERM content cannot be empty", ErrHorizonLimit)
		}
		return nil, nil
	}
	if slug != SlugShortTerm {
		return nil, nil
	}
	chars := utf8.RuneCountInString(content)
	if chars > ShortTermHardMaxChars {
		return nil, fmt.Errorf("%w: SHORT_TERM is %d characters (target <= %d, hard limit %d)", ErrHorizonLimit, chars, ShortTermTargetChars, ShortTermHardMaxChars)
	}
	var warnings []string
	if chars > ShortTermSoftWarnChars {
		warnings = append(warnings, fmt.Sprintf("SHORT_TERM is %d/%d characters; prune stale items into canonical pages soon", chars, ShortTermTargetChars))
	}
	return warnings, nil
}
