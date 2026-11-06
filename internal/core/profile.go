package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/arcadia/amg/pkg/model"
)

// receiverProfileGeneration is the stable digest of one resolved new-session
// dispatch target: the owner, the Harness, the canonical workspace, the
// Runtime's immutable registration revision, and the full frozen launch
// snapshot including instruction and resolved launch budget. Liveness fields
// are deliberately absent: an online/offline transition, a heartbeat or an
// endpoint generation never invalidates a pending Task.
func receiverProfileGeneration(ownerID string, setup model.NewSessionSetup, budget *model.LaunchBudget, registrationRevision string) string {
	resolved, err := normalizeLaunchBudget(budget)
	if err != nil {
		resolved = model.LaunchBudget{Limit: defaultLaunchBudgetLimit, Window: defaultLaunchBudgetWindow.String()}
	}
	args := append([]string(nil), setup.Args...)
	payload, _ := json.Marshal(struct {
		Owner        string   `json:"owner"`
		Harness      string   `json:"harness"`
		Workspace    string   `json:"workspace"`
		Runtime      string   `json:"runtime"`
		Registration string   `json:"registration"`
		Instructions string   `json:"instruction"`
		Args         []string `json:"args"`
		BudgetLimit  int      `json:"budget_limit"`
		BudgetWindow string   `json:"budget_window"`
	}{
		Owner:        strings.TrimSpace(ownerID),
		Harness:      strings.TrimSpace(setup.Harness),
		Workspace:    model.CanonicalWorkspace(setup.Workspace),
		Runtime:      strings.TrimSpace(setup.Runtime),
		Registration: registrationRevision,
		Instructions: setup.Instruction,
		Args:         args,
		BudgetLimit:  resolved.Limit,
		BudgetWindow: resolved.Window,
	})
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// runtimeRegistrationRevision reads the immutable registration digest of one
// declared Runtime. An unknown Runtime keeps an empty revision: the profile is
// still deterministic, and an unregistered target is refused by the existing
// verifyRuntimeTarget gate before any launch.
func (s *Service) runtimeRegistrationRevision(runtimeID string) string {
	if s.runtimes == nil {
		return ""
	}
	spec, ok := s.runtimes.Runtime(strings.TrimSpace(runtimeID))
	if !ok {
		return ""
	}
	return spec.RegistrationRevision
}

// sessionProfile resolves one registered Session's immutable audience profile.
// An ended Session keeps the profile it registered with.
func (s *Service) sessionProfile(ctx context.Context, sessionID string) (model.SessionProfile, bool, error) {
	var owner, harness, workspace string
	err := s.db.QueryRowContext(ctx, `
		SELECT COALESCE(owner_id, ''), harness, workspace FROM subscribers WHERE id = ? AND kind = 'session'
	`, strings.TrimSpace(sessionID)).Scan(&owner, &harness, &workspace)
	if err == sql.ErrNoRows {
		return model.SessionProfile{}, false, nil
	}
	if err != nil {
		return model.SessionProfile{}, false, fmt.Errorf("failed to read session profile: %w", err)
	}
	profile := model.NewSessionProfile(owner, harness, workspace)
	return profile, true, nil
}

// SessionProfile exposes the profile and its digest to the host wiring that
// binds a named Inbox. It is read-only and never creates a row.
func (s *Service) SessionProfile(ctx context.Context, sessionID string) (model.SessionProfile, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return model.SessionProfile{}, false, ErrClosed
	}
	return s.sessionProfile(ctx, sessionID)
}

// subscriptionProfileGeneration resolves the immutable profile generation of
// one stored subscription revision. A missing setup (an in-session or legacy
// rule) has no launch profile.
func subscriptionProfileGeneration(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, subscriptionID string, revision uint64, registrationRevision string) (string, error) {
	var owner, setupJSON, budgetJSON, mode string
	err := q.QueryRowContext(ctx, `
		SELECT rv.owner_id, COALESCE(rv.setup_json, ''), COALESCE(rv.budget_json, ''), s.mode
		FROM subscription_revisions rv
		JOIN subscriptions s ON s.id = rv.subscription_id
		WHERE rv.subscription_id = ? AND rv.revision = ?
	`, subscriptionID, revision).Scan(&owner, &setupJSON, &budgetJSON, &mode)
	if err != nil {
		return "", err
	}
	if mode != model.SubscriptionModeNewSession || setupJSON == "" {
		return "", nil
	}
	var setup model.NewSessionSetup
	if err := json.Unmarshal([]byte(setupJSON), &setup); err != nil {
		return "", fmt.Errorf("stored new-session setup is unreadable: %w", err)
	}
	var budget *model.LaunchBudget
	if budgetJSON != "" {
		var parsed model.LaunchBudget
		if err := json.Unmarshal([]byte(budgetJSON), &parsed); err == nil {
			budget = &parsed
		}
	}
	return receiverProfileGeneration(owner, setup, budget, registrationRevision), nil
}

// sortedStrings is a small helper for deterministic digests.
func sortedStrings(values []string) []string {
	out := append([]string(nil), values...)
	sort.Strings(out)
	return out
}
