package schema

import (
	"errors"
	"time"
)

type ScopeType string

const (
	ScopeUser  ScopeType = "user"
	ScopeBot   ScopeType = "bot"
	ScopeSpace ScopeType = "space"
	ScopeOrg   ScopeType = "org"
)

type EpistemicKind string

const (
	EpistemicFact       EpistemicKind = "fact"
	EpistemicDecision   EpistemicKind = "decision"
	EpistemicPreference EpistemicKind = "preference"
	EpistemicOpenLoop   EpistemicKind = "open_loop"
	EpistemicInference  EpistemicKind = "inference"
)

type EvidenceStrength string

const (
	EvidenceStrong EvidenceStrength = "strong"
	EvidenceWeak   EvidenceStrength = "weak"
	EvidenceNone   EvidenceStrength = "none"
)

const (
	SlugLongTerm  = "LONG_TERM"
	SlugShortTerm = "SHORT_TERM"

	ShortTermSoftWarnChars = 4200
	ShortTermTargetChars   = 5000
	ShortTermHardMaxChars  = 5500

	ExtractorVersion = 1
)

var (
	ErrNotFound       = errors.New("memory page not found")
	ErrConflict       = errors.New("memory version conflict")
	ErrForbidden      = errors.New("memory access forbidden")
	ErrInvalidSlug    = errors.New("invalid memory slug")
	ErrInvalidScope   = errors.New("invalid memory scope")
	ErrLongTermLocked = errors.New("LONG_TERM is read-only for normal turns; only dream may update it")
	ErrHorizonLimit   = errors.New("SHORT_TERM exceeds maximum character ceiling")
	ErrDreamActive    = errors.New("a dream run is already active for this scope")
	ErrEditMismatch   = errors.New("old_text was not found uniquely in page")
)

type Scope struct {
	OrgID     string    `json:"org_id"`
	ScopeType ScopeType `json:"scope_type"`
	ScopeID   string    `json:"scope_id"`
}

func (s Scope) Label() string {
	return string(s.ScopeType) + ":" + s.ScopeID
}

type LinkRef struct {
	ID             int64         `json:"id,omitempty"`
	FromSlug       string        `json:"from_slug,omitempty"`
	Slug           string        `json:"slug"`
	Type           string        `json:"type"`
	Source         string        `json:"source"`
	EpistemicKind  EpistemicKind `json:"epistemic_kind,omitempty"`
	Confidence     float32       `json:"confidence,omitempty"`
	ValidFrom      *time.Time    `json:"valid_from,omitempty"`
	ValidUntil     *time.Time    `json:"valid_until,omitempty"`
	Display        string        `json:"display,omitempty"`
	Context        string        `json:"context,omitempty"`
	Historical     bool          `json:"historical,omitempty"`
}

type Page struct {
	ID               int64          `json:"id"`
	Scope            Scope          `json:"scope"`
	Slug             string         `json:"slug"`
	Lane             string         `json:"lane"`
	Title            string         `json:"title"`
	Aliases          []string       `json:"aliases,omitempty"`
	Frontmatter      map[string]any `json:"frontmatter,omitempty"`
	BodyMD           string         `json:"body_md"`
	BodyChars        int            `json:"body_chars"`
	Version          string         `json:"version"`
	SourceOccurredAt *time.Time     `json:"source_occurred_at,omitempty"`
	SupersededBy     string         `json:"superseded_by,omitempty"`
	UpdatedBy        string         `json:"updated_by,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
	Links            []LinkRef      `json:"links,omitempty"`
	Backlinks        []LinkRef      `json:"backlinks,omitempty"`
	Suggestions      []string       `json:"suggestions,omitempty"`
	Warnings         []string       `json:"warnings,omitempty"`
}

type PageSummary struct {
	Scope            Scope      `json:"scope"`
	Slug             string     `json:"slug"`
	Lane             string     `json:"lane"`
	Title            string     `json:"title"`
	BodyChars        int        `json:"body_chars"`
	Version          string     `json:"version"`
	TaskStatus       string     `json:"task_status,omitempty"`
	SourceOccurredAt *time.Time `json:"source_occurred_at,omitempty"`
	UpdatedAt        time.Time  `json:"updated_at"`
}

type Revision struct {
	ID            int64     `json:"id"`
	PageID        int64     `json:"page_id"`
	Version       string    `json:"version"`
	ParentVersion string    `json:"parent_version,omitempty"`
	BodyMD        string    `json:"body_md"`
	ChangeSource  string    `json:"change_source"`
	DreamRunID    string    `json:"dream_run_id,omitempty"`
	ActorUserID   string    `json:"actor_user_id,omitempty"`
	Summary       string    `json:"summary,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

type WriteRequest struct {
	Scope            Scope
	Slug             string
	Content          string
	ExpectedVersion  string
	ForceCreate      bool
	ChangeSource     string // user | agent | dream | ingest | revert
	DreamRunID       string
	ActorUserID      string
	Summary          string
	SourceOccurredAt *time.Time
	SupersededBy     string
	IsNoise          *bool
	AllowLongTerm    bool
	EnqueueIngest    bool
	Provider         string
	ExternalKey      string
}

type EditRequest struct {
	Scope           Scope
	Slug            string
	OldText         string
	NewText         string
	ExpectedVersion string
	ChangeSource    string
	DreamRunID      string
	ActorUserID     string
	Summary         string
	AllowLongTerm   bool
}

type AppendDailyRequest struct {
	Scope        Scope
	Date         time.Time
	Section      string // Notes | Open Loops
	Bullet       string
	ChangeSource string
	ActorUserID  string
}

type ListOptions struct {
	Scopes     []Scope
	Prefix     string
	Lane       string
	TaskStatus string
	Limit      int
	Offset     int
}

type SearchOptions struct {
	Scopes       []Scope
	Query        string
	After        *time.Time
	Before       *time.Time
	PointInTime  *time.Time
	Limit        int
	Deep         bool
	IncludeNoise bool
}

type SearchHit struct {
	Scope            Scope         `json:"scope"`
	Slug             string        `json:"slug"`
	Lane             string        `json:"lane"`
	Title            string        `json:"title"`
	Snippet          string        `json:"snippet"`
	Score            float64       `json:"score"`
	Via              []string      `json:"via"`
	EpistemicKind    EpistemicKind `json:"epistemic_kind,omitempty"`
	SourceOccurredAt *time.Time    `json:"source_occurred_at,omitempty"`
	UpdatedAt        time.Time     `json:"updated_at"`
	StaleDays        int           `json:"stale_days,omitempty"`
	HasContradiction bool          `json:"has_contradiction,omitempty"`
	SupersededBy     string        `json:"superseded_by,omitempty"`
}

type SearchResponse struct {
	Query            string           `json:"query"`
	EvidenceStrength EvidenceStrength `json:"evidence_strength"`
	Abstain          bool             `json:"abstain"`
	Hits             []SearchHit      `json:"hits"`
	GraphHits        int              `json:"graph_hits"`
	DurationMs       int64            `json:"duration_ms"`
}

type GrepOptions struct {
	Scopes       []Scope
	Pattern      string
	Prefix       string
	Limit        int
	IncludeNoise bool
}

type GrepLine struct {
	LineNumber int    `json:"line_number"`
	Text       string `json:"text"`
}

type GrepMatch struct {
	Scope Scope      `json:"scope"`
	Slug  string     `json:"slug"`
	Title string     `json:"title"`
	Lines []GrepLine `json:"lines"`
}

type IngestItem struct {
	ID          int64      `json:"id"`
	Scope       Scope      `json:"scope"`
	PageID      int64      `json:"page_id"`
	Slug        string     `json:"slug"`
	Provider    string     `json:"provider"`
	ExternalKey string     `json:"external_key,omitempty"`
	NoiseScore  float32    `json:"noise_score"`
	NoiseReason string     `json:"noise_reason,omitempty"`
	Status      string     `json:"status"`
	DreamRunID  string     `json:"dream_run_id,omitempty"`
	LeasedUntil *time.Time `json:"leased_until,omitempty"`
	PendingAt   time.Time  `json:"pending_at"`
	SettledAt   *time.Time `json:"settled_at,omitempty"`
}

type DreamRun struct {
	ID               string     `json:"id"`
	Scope            Scope      `json:"scope"`
	TriggerKind      string     `json:"trigger_kind"`
	Status           string     `json:"status"`
	Model            string     `json:"model,omitempty"`
	SourcesProcessed int        `json:"sources_processed"`
	PagesChanged     int        `json:"pages_changed"`
	RunSlug          string     `json:"run_slug,omitempty"`
	ReviewSlug       string     `json:"review_slug,omitempty"`
	Warnings         []string   `json:"warnings,omitempty"`
	StartedAt        time.Time  `json:"started_at"`
	FinishedAt       *time.Time `json:"finished_at,omitempty"`
}

type RollbackConflict struct {
	Path            string `json:"path"`
	ExpectedVersion string `json:"expected_version"`
	CurrentVersion  string `json:"current_version,omitempty"`
	Reason          string `json:"reason"`
}

type RollbackResult struct {
	DreamRunID        string             `json:"dream_run_id"`
	RevertedPages     int                `json:"reverted_pages"`
	AlreadyRolledBack bool               `json:"already_rolled_back,omitempty"`
	Conflicts         []RollbackConflict `json:"conflicts,omitempty"`
}

type ConflictError struct {
	Current Page
}

func (e *ConflictError) Error() string {
	return ErrConflict.Error()
}

func (e *ConflictError) Unwrap() error {
	return ErrConflict
}

type NotFoundError struct {
	Slug        string
	Suggestions []string
}

func (e *NotFoundError) Error() string {
	return ErrNotFound.Error()
}

func (e *NotFoundError) Unwrap() error {
	return ErrNotFound
}
