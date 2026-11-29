package markdown

import (
	"testing"

	"github.com/cambridgeadvancedsystems/jaz-memory/schema"
)

func TestParseFrontmatterRelationsAndBiTemporal(t *testing.T) {
	raw := `---
title: Elena Rostova
aliases: [Elena, E. Rostova]
date: 2026-06-15
relations:
  - target: companies/northstar
    type: works_at
    valid_from: "2024-01-01"
    valid_until: "2026-05-01"
    context: Former VP Engineering
  - target: companies/helix
    type: works_at
    valid_from: "2026-05-02"
    context: Chief Architect
---

# Elena Rostova

## Current
- Chief Architect at [[companies/helix]]. [Source: User, 2026-06-15]

## Relationships
- [[people/lukasz]] - works with on robotics.
`
	p := Parse("people/elena", raw)
	if p.Title != "Elena Rostova" {
		t.Fatalf("unexpected title: %q", p.Title)
	}
	if len(p.Aliases) < 3 {
		t.Fatalf("expected >=3 aliases, got %v", p.Aliases)
	}
	foundHistorical := false
	foundActive := false
	foundWorksWith := false
	for _, l := range p.Links {
		if l.TargetSlug == "companies/northstar" && l.LinkType == "works_at" && l.ValidUntil != nil {
			foundHistorical = true
		}
		if l.TargetSlug == "companies/helix" && l.LinkType == "works_at" && l.ValidUntil == nil {
			foundActive = true
		}
		if l.TargetSlug == "people/lukasz" && l.LinkType == "works_with" {
			foundWorksWith = true
		}
	}
	if !foundHistorical || !foundActive || !foundWorksWith {
		t.Fatalf("missing expected links: hist=%v active=%v works_with=%v links=%+v", foundHistorical, foundActive, foundWorksWith, p.Links)
	}
}

func TestClassifyNoise(t *testing.T) {
	otp := ClassifyNoise("sources/email/2026/11/29/otp", "Your login verification code", "From: no-reply@auth.example\nYour one-time verification code is 482910.")
	if !otp.IsNoise {
		t.Fatalf("expected OTP email to be classified as noise: %+v", otp)
	}
	human := ClassifyNoise("sources/email/2026/11/29/deal", "Re: NDA and invoice schedule", "From: partner@acme.example\nSigned NDA attached for tomorrow's meeting.")
	if human.IsNoise {
		t.Fatalf("expected human deal email NOT to be noise: %+v", human)
	}
	wiki := ClassifyNoise("projects/auth", "OTP Login Design", "Verification code flow design.")
	if wiki.IsNoise {
		t.Fatalf("canonical wiki page must never be classified as noise: %+v", wiki)
	}
}

func TestSurgicalEditAndDailyAppend(t *testing.T) {
	out, err := ApplySurgicalEdit("alpha\nbeta\ngamma\n", "beta", "BETA")
	if err != nil || out != "alpha\nBETA\ngamma\n" {
		t.Fatalf("unexpected edit result: %q err=%v", out, err)
	}
	if _, err := ApplySurgicalEdit("dup\ndup\n", "dup", "x"); err == nil {
		t.Fatal("expected error for non-unique old_text")
	}

	daily := RenderDailySkeleton(schema.Page{}.CreatedAt)
	daily = AppendToSection(daily, "Notes", "Shipped pure Postgres memory")
	daily = AppendToSection(daily, "Open Loops", "Verify Tier 1 benchmark")
	if !containsAny(daily, "- Shipped pure Postgres memory") || !containsAny(daily, "- Verify Tier 1 benchmark") {
		t.Fatalf("unexpected daily content:\n%s", daily)
	}
}
