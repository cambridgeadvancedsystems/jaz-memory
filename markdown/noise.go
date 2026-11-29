package markdown

import (
	"regexp"
	"strings"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

type NoiseAssessment struct {
	Score   float32 `json:"score"`
	IsNoise bool    `json:"is_noise"`
	Reason  string  `json:"reason,omitempty"`
}

var (
	otpCodeRE     = regexp.MustCompile(`(?i)\b(?:verification|security|login|sign-?in|one-?time|2fa|mfa|otp)\s+(?:code|pin|passcode)\b`)
	noReplyRE     = regexp.MustCompile(`(?i)\b(?:no-?reply|donotreply|mailer-daemon|notifications?@|alerts?@|automated@|bounce@)\b`)
	unsubscribeRE = regexp.MustCompile(`(?i)\b(?:list-unsubscribe|unsubscribe from this|manage your email preferences|view in browser|opt out of marketing)\b`)
	receiptRE     = regexp.MustCompile(`(?i)\b(?:order confirmation|your receipt from|tracking number|has shipped|package delivered|billing statement ready|auto-?pay confirmation)\b`)
	ciAlertRE     = regexp.MustCompile(`(?i)\b(?:run failed:|workflow run|dependabot|codecov|build succeeded|build failed|github actions)\b`)
)

// ClassifyNoise deterministically flags low-signal ingested sources (OTPs,
// newsletters, automated alerts, generic shipping/receipt emails) so nightly
// dream consolidation does not burn LLM tokens skipping boilerplate.
// Canonical pages, daily logs, horizons, and inbox notes are never classified as noise.
func ClassifyNoise(slug, title, body string) NoiseAssessment {
	lane := schema.LaneFromSlug(slug)
	if lane != "sources" {
		return NoiseAssessment{}
	}
	if strings.HasPrefix(slug, "sources/agent/") {
		return NoiseAssessment{}
	}

	combined := title + "\n" + body
	lower := strings.ToLower(combined)

	var score float32
	var reasons []string

	if otpCodeRE.MatchString(combined) {
		score += 0.90
		reasons = append(reasons, "otp_verification")
	}
	if unsubscribeRE.MatchString(combined) {
		score += 0.60
		reasons = append(reasons, "marketing_newsletter")
	}
	if noReplyRE.MatchString(combined) {
		score += 0.35
		reasons = append(reasons, "noreply_sender")
	}
	if receiptRE.MatchString(combined) {
		score += 0.45
		reasons = append(reasons, "automated_receipt")
	}
	if ciAlertRE.MatchString(combined) {
		score += 0.65
		reasons = append(reasons, "ci_notification")
	}

	// Preserve emails with clear human reply / decision / contract / meeting signals.
	if strings.Contains(lower, "re:") || strings.Contains(lower, "fwd:") ||
		strings.Contains(lower, "invoice") || strings.Contains(lower, "contract") ||
		strings.Contains(lower, "nda") || strings.Contains(lower, "safe") ||
		strings.Contains(lower, "schedule") || strings.Contains(lower, "meeting") {
		score -= 0.40
	}
	if score < 0 {
		score = 0
	}
	if score > 1.0 {
		score = 1.0
	}
	return NoiseAssessment{
		Score:   score,
		IsNoise: score >= 0.70,
		Reason:  strings.Join(reasons, ","),
	}
}
