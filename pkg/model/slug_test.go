package model

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateSlug(t *testing.T) {
	valid := []string{
		"a",
		"0",
		"ops-alerts",
		"team_inbox_1",
		"task-2026-01",
		strings.Repeat("a", 64),
	}
	for _, id := range valid {
		got, err := ValidateSlug(id)
		if err != nil || got != id {
			t.Errorf("ValidateSlug(%q) = (%q, %v), want (%q, nil)", id, got, err, id)
		}
	}

	invalid := []string{
		"",
		" leading",
		"trailing ",
		"-starts-dash",
		"_starts-under",
		"UpperCase",
		"repo.luna", // dots not allowed in strict slug
		"has space",
		"has/slash",
		"has:colon",
		strings.Repeat("a", 65),
		"superseded:abc",
		"session.123",
		"agent.luna",
		"inbox.main",
		"channel:ops",
		"INBOX.main",
	}
	for _, id := range invalid {
		if _, err := ValidateSlug(id); err == nil {
			t.Errorf("ValidateSlug(%q) succeeded, want error", id)
		}
	}
}

func TestValidateAgentSlug(t *testing.T) {
	valid := []string{
		"luna",
		"repo.luna",
		"factory-io-mono.luna",
		"agent_fact",
		"shared-id",
		"a1.b2_c3-d4",
		strings.Repeat("x", 64),
	}
	for _, id := range valid {
		got, err := ValidateAgentSlug(id)
		if err != nil || got != id {
			t.Errorf("ValidateAgentSlug(%q) = (%q, %v), want (%q, nil)", id, got, err, id)
		}
	}

	invalid := []string{
		"",
		".starts-dot",
		" repo.luna",
		"repo.luna ",
		"Repo.Luna",
		"bad/name",
		"bad name",
		strings.Repeat("x", 65),
		"superseded:old",
		"session.abc",
		"agent.luna",
		"inbox.alerts",
		"channel:general",
	}
	for _, id := range invalid {
		if _, err := ValidateAgentSlug(id); err == nil {
			t.Errorf("ValidateAgentSlug(%q) succeeded, want error", id)
		}
	}
}

func TestAmbiguousError(t *testing.T) {
	err := &AmbiguousError{
		Query:      "alerts",
		Kind:       "inbox",
		Candidates: []string{"inb_1", "inb_2"},
	}
	if !errors.Is(err, ErrAmbiguous) {
		t.Fatalf("expected errors.Is(err, ErrAmbiguous) to be true")
	}
	msg := err.Error()
	for _, want := range []string{"ambiguous", "inbox", "alerts", "inb_1", "inb_2"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error message %q missing %q", msg, want)
		}
	}
}
