package pool

import (
	"container/heap"
	"errors"
	"hash/fnv"
	"math"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hm2899/grokcli-2api/internal/upstream/grok"
)

var ErrNoEligibleAccounts = errors.New("no eligible accounts")

var localSequence atomic.Uint64

type Candidate struct {
	ID               string
	Token            string
	Email            string
	UserID           string
	TeamID           string
	ExpiresAt        *time.Time
	Enabled          bool
	DisabledForQuota bool
	CooldownUntil    *time.Time
	BlockedModels    map[string]any
	RequestCount     int64
	Weight           int
	Preferred        bool
}

func (c Candidate) Eligible(model string, now time.Time) bool {
	if strings.TrimSpace(c.ID) == "" || strings.TrimSpace(c.Token) == "" {
		return false
	}
	if !c.Enabled || c.DisabledForQuota {
		return false
	}
	if c.ExpiresAt != nil && !c.ExpiresAt.After(now) {
		return false
	}
	if c.CooldownUntil != nil && c.CooldownUntil.After(now) {
		return false
	}
	return !modelBlocked(c.BlockedModels, model, now)
}

func (c Candidate) UpstreamAccount() grok.Account {
	return grok.Account{ID: c.ID, Token: c.Token}
}

func Pick(candidates []Candidate, model, mode string, now time.Time) (Candidate, error) {
	chain := Chain(candidates, model, mode, now, 1)
	if len(chain) == 0 {
		return Candidate{}, ErrNoEligibleAccounts
	}
	return chain[0], nil
}

func Chain(candidates []Candidate, model, mode string, now time.Time, max int) []Candidate {
	return ChainAt(candidates, model, mode, now, max, localSequence.Add(1))
}

// ChainAt builds a bounded failover chain. The sequence provides cluster-wide
// tie rotation when supplied by Redis; callers without Redis use Chain's local
// monotonic sequence.
func ChainAt(candidates []Candidate, model, mode string, now time.Time, max int, sequence uint64) []Candidate {
	eligible := make([]Candidate, 0, len(candidates))
	var sticky *Candidate
	for _, candidate := range candidates {
		if candidate.Eligible(model, now) {
			if candidate.Preferred && sticky == nil {
				copy := candidate
				sticky = &copy
				continue
			}
			eligible = append(eligible, candidate)
		}
	}
	if len(eligible) == 0 && sticky == nil {
		return nil
	}
	total := len(eligible)
	if sticky != nil {
		total++
	}
	if max <= 0 || max > total {
		max = total
	}
	out := make([]Candidate, 0, max)
	if sticky != nil && max > 0 {
		out = append(out, *sticky)
	}
	remaining := max - len(out)
	if remaining <= 0 {
		return out
	}
	return append(out, topCandidates(eligible, strings.ToLower(strings.TrimSpace(mode)), remaining, sequence)...)
}

func topCandidates(candidates []Candidate, mode string, limit int, sequence uint64) []Candidate {
	if limit <= 0 || len(candidates) == 0 {
		return nil
	}
	if limit > len(candidates) {
		limit = len(candidates)
	}
	h := &rankedHeap{mode: mode, sequence: sequence, items: make([]Candidate, 0, limit)}
	heap.Init(h)
	for _, candidate := range candidates {
		if h.Len() < limit {
			heap.Push(h, candidate)
			continue
		}
		if betterCandidate(candidate, h.items[0], mode, sequence) {
			h.items[0] = candidate
			heap.Fix(h, 0)
		}
	}
	out := append([]Candidate(nil), h.items...)
	sort.Slice(out, func(i, j int) bool {
		return betterCandidate(out[i], out[j], mode, sequence)
	})
	return out
}

type rankedHeap struct {
	items    []Candidate
	mode     string
	sequence uint64
}

func (h rankedHeap) Len() int { return len(h.items) }
func (h rankedHeap) Less(i, j int) bool {
	// Keep the worst selected candidate at the root for bounded replacement.
	return betterCandidate(h.items[j], h.items[i], h.mode, h.sequence)
}
func (h rankedHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rankedHeap) Push(value any) {
	h.items = append(h.items, value.(Candidate))
}
func (h *rankedHeap) Pop() any {
	last := len(h.items) - 1
	value := h.items[last]
	h.items = h.items[:last]
	return value
}

func betterCandidate(a, b Candidate, mode string, sequence uint64) bool {
	switch mode {
	case "least_used":
		if a.RequestCount != b.RequestCount {
			return a.RequestCount < b.RequestCount
		}
		if a.Weight != b.Weight {
			return a.Weight > b.Weight
		}
	case "random":
		ak, bk := weightedRandomKey(a, sequence), weightedRandomKey(b, sequence)
		if ak != bk {
			return ak < bk
		}
	default: // round_robin: prioritize weight/load, rotate equal candidates.
		if a.Weight != b.Weight {
			return a.Weight > b.Weight
		}
		if a.RequestCount != b.RequestCount {
			return a.RequestCount < b.RequestCount
		}
		ar, br := tieRank(a.ID, sequence), tieRank(b.ID, sequence)
		if ar != br {
			return ar < br
		}
	}
	return a.ID < b.ID
}

func weightedRandomKey(candidate Candidate, sequence uint64) float64 {
	weight := candidate.Weight
	if weight < 1 {
		weight = 1
	}
	// Exponential-race sampling gives weighted random selection without replacement.
	u := (float64(tieRank(candidate.ID, sequence)>>11) + 1) / (float64(uint64(1)<<53) + 1)
	return -math.Log(u) / float64(weight)
}

func tieRank(id string, sequence uint64) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	value := h.Sum64() ^ (sequence + 0x9e3779b97f4a7c15)
	// SplitMix64 finalizer prevents adjacent sequence values from preserving order.
	value ^= value >> 30
	value *= 0xbf58476d1ce4e5b9
	value ^= value >> 27
	value *= 0x94d049bb133111eb
	return value ^ (value >> 31)
}

func modelBlocked(blocked map[string]any, model string, now time.Time) bool {
	model = strings.TrimSpace(model)
	if model == "" || len(blocked) == 0 {
		return false
	}
	value, ok := blocked[model]
	if !ok {
		value, ok = blocked[strings.ToLower(model)]
	}
	if !ok || value == nil {
		return false
	}
	nowUnix := float64(now.Unix())
	switch v := value.(type) {
	case bool:
		return v
	case float64:
		return numericBlockActive(v, nowUnix)
	case float32:
		return numericBlockActive(float64(v), nowUnix)
	case int64:
		return numericBlockActive(float64(v), nowUnix)
	case int:
		return numericBlockActive(float64(v), nowUnix)
	case string:
		s := strings.TrimSpace(v)
		if s == "" || s == "0" || strings.EqualFold(s, "false") {
			return false
		}
		return true
	case map[string]any:
		if b, ok := v["blocked"].(bool); ok && !b {
			return false
		}
		if until, ok := v["until"]; ok && until != nil {
			var u float64
			switch x := until.(type) {
			case float64:
				u = x
			case float32:
				u = float64(x)
			case int:
				u = float64(x)
			case int64:
				u = float64(x)
			case string:
				// ignore parse errors -> treat permanent
			}
			if u > 1e12 {
				u = u / 1000
			}
			if u > 0 {
				return u > nowUnix
			}
		}
		return true
	default:
		return true
	}
}

func numericBlockActive(v, nowUnix float64) bool {
	if v <= 0 {
		return true // permanent marker
	}
	u := v
	if u > 1e12 {
		u = u / 1000
	}
	// unix timestamp after 2020-01-01 => until
	if u > 1577836800 {
		return u > nowUnix
	}
	// small numbers like 1 => permanent true
	return true
}
