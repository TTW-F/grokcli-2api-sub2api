package pool

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestCandidateEligibility(t *testing.T) {
	now := time.Unix(1000, 0)
	future := now.Add(time.Minute)
	past := now.Add(-time.Minute)
	cases := []struct {
		name string
		c    Candidate
		want bool
	}{
		{"ok", Candidate{ID: "a", Token: "tok", Enabled: true}, true},
		{"missing token", Candidate{ID: "a", Enabled: true}, false},
		{"disabled", Candidate{ID: "a", Token: "tok", Enabled: false}, false},
		{"quota", Candidate{ID: "a", Token: "tok", Enabled: true, DisabledForQuota: true}, false},
		{"expired", Candidate{ID: "a", Token: "tok", Enabled: true, ExpiresAt: &past}, false},
		{"cooldown", Candidate{ID: "a", Token: "tok", Enabled: true, CooldownUntil: &future}, false},
		{"model blocked", Candidate{ID: "a", Token: "tok", Enabled: true, BlockedModels: map[string]any{"grok-4.5": true}}, false},
	}
	for _, tc := range cases {
		if got := tc.c.Eligible("grok-4.5", now); got != tc.want {
			t.Fatalf("%s eligible=%v want %v", tc.name, got, tc.want)
		}
	}
}

func TestChainSortsAndLimits(t *testing.T) {
	now := time.Unix(1000, 0)
	candidates := []Candidate{
		{ID: "busy", Token: "t", Enabled: true, RequestCount: 10, Weight: 1},
		{ID: "idle", Token: "t", Enabled: true, RequestCount: 1, Weight: 1},
		{ID: "heavy", Token: "t", Enabled: true, RequestCount: 5, Weight: 3},
	}
	least := Chain(candidates, "grok", "least_used", now, 2)
	if len(least) != 2 || least[0].ID != "idle" || least[1].ID != "heavy" {
		t.Fatalf("unexpected least_used chain %#v", least)
	}
	rr := Chain(candidates, "grok", "round_robin", now, 1)
	if len(rr) != 1 || rr[0].ID != "heavy" {
		t.Fatalf("unexpected weighted chain %#v", rr)
	}
}

func TestChainLargePoolReturnsGlobalBestCandidates(t *testing.T) {
	now := time.Unix(1000, 0)
	candidates := make([]Candidate, 0, 1000)
	for i := 999; i >= 0; i-- {
		candidates = append(candidates, Candidate{
			ID:           fmt.Sprintf("account-%04d", i),
			Token:        "t",
			Enabled:      true,
			RequestCount: int64(i),
			Weight:       1,
		})
	}
	chain := Chain(candidates, "grok", "least_used", now, 6)
	if len(chain) != 6 {
		t.Fatalf("chain len=%d want 6", len(chain))
	}
	for i, candidate := range chain {
		want := fmt.Sprintf("account-%04d", i)
		if candidate.ID != want {
			t.Fatalf("chain[%d]=%q want %q", i, candidate.ID, want)
		}
	}
}

func TestChainRandomModeDistributesHeads(t *testing.T) {
	now := time.Unix(1000, 0)
	candidates := make([]Candidate, 64)
	for i := range candidates {
		candidates[i] = Candidate{ID: fmt.Sprintf("account-%02d", i), Token: "t", Enabled: true, Weight: 1}
	}
	heads := map[string]struct{}{}
	for i := 0; i < 64; i++ {
		chain := ChainAt(candidates, "grok", "random", now, 6, uint64(i+1))
		if len(chain) != 6 {
			t.Fatalf("chain len=%d want 6", len(chain))
		}
		heads[chain[0].ID] = struct{}{}
	}
	if len(heads) < 8 {
		t.Fatalf("random mode produced only %d distinct heads: %#v", len(heads), heads)
	}
}

func TestChainKeepsStickyFirstInRandomMode(t *testing.T) {
	now := time.Unix(1000, 0)
	chain := ChainAt([]Candidate{
		{ID: "normal-a", Token: "t", Enabled: true, Weight: 100},
		{ID: "sticky", Token: "t", Enabled: true, Preferred: true, Weight: 1},
		{ID: "normal-b", Token: "t", Enabled: true, Weight: 100},
	}, "grok", "random", now, 2, 42)
	if len(chain) != 2 || chain[0].ID != "sticky" {
		t.Fatalf("sticky was not pinned first: %#v", chain)
	}
}

func BenchmarkChainLargePool(b *testing.B) {
	now := time.Unix(1000, 0)
	candidates := make([]Candidate, 10_000)
	for i := range candidates {
		candidates[i] = Candidate{
			ID:           fmt.Sprintf("account-%05d", i),
			Token:        "t",
			Enabled:      true,
			RequestCount: int64((i * 7919) % 10007),
			Weight:       1 + i%3,
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Chain(candidates, "grok", "least_used", now, 6)
	}
}

func TestPickNoEligible(t *testing.T) {
	_, err := Pick([]Candidate{{ID: "disabled", Token: "t", Enabled: false}}, "grok", "round_robin", time.Now())
	if !errors.Is(err, ErrNoEligibleAccounts) {
		t.Fatalf("expected ErrNoEligibleAccounts, got %v", err)
	}
}

func TestModelBlockedObjectUntil(t *testing.T) {
	now := time.Unix(1_700_000_100, 0)
	blocked := map[string]any{
		"grok-4.5": map[string]any{"until": float64(1_700_000_200), "source": "temp_usage"},
	}
	if !modelBlocked(blocked, "grok-4.5", now) {
		t.Fatal("future until should block")
	}
	blocked["grok-4.5"] = map[string]any{"until": float64(1_700_000_000)}
	if modelBlocked(blocked, "grok-4.5", now) {
		t.Fatal("past until should not block")
	}
	// other model not blocked
	if modelBlocked(blocked, "grok-3", now) {
		t.Fatal("unrelated model should not block")
	}
}
