package redis

import (
	"context"
	"math"
	"time"
)

type PickObserver struct {
	Client *Client
}

func NewPickObserver(client *Client) PickObserver {
	return PickObserver{Client: client}
}

func (o PickObserver) LoadPenalty(ctx context.Context, accountID string) int64 {
	if o.Client == nil {
		return 0
	}
	inflight, err := o.Client.GetInflight(ctx, accountID)
	if err != nil {
		return 0
	}
	return inflight * 1000
}

// LoadPenalties batches inflight lookups for a candidate window (hot path).
func (o PickObserver) LoadPenalties(ctx context.Context, accountIDs []string) map[string]int64 {
	out := map[string]int64{}
	if o.Client == nil || len(accountIDs) == 0 {
		return out
	}
	inflight := o.Client.GetInflightMany(ctx, accountIDs)
	for id, n := range inflight {
		if n > 0 {
			out[id] = n * 1000
		}
	}
	return out
}

func (o PickObserver) LoadSchedulingState(ctx context.Context, accountIDs []string) (map[string]int64, uint64) {
	if o.Client == nil {
		return map[string]int64{}, 0
	}
	inflight, quality, sequence := o.Client.GetSchedulingState(ctx, accountIDs)
	penalties := make(map[string]int64, len(inflight)+len(quality))
	for id, count := range inflight {
		if count > 0 {
			penalties[id] = count * 1000
		}
	}
	for id, item := range quality {
		penalties[id] += runtimeQualityPenalty(item)
	}
	return penalties, sequence
}

func runtimeQualityPenalty(quality RuntimeQuality) int64 {
	if quality.Samples <= 0 {
		return 0
	}
	confidence := math.Min(1, float64(quality.Samples)/5)
	penalty := math.Max(0, math.Min(1, quality.ErrorEWMA)) * 12 * confidence
	if quality.TTFTEWMA > 0 {
		penalty += math.Min(8, math.Log1p(quality.TTFTEWMA/3000)*2) * confidence
	}
	return int64(math.Round(penalty * 100))
}

func (o PickObserver) MarkPick(ctx context.Context, accountID string) {
	if o.Client == nil {
		return
	}
	// Make the mark visible before the next concurrent request ranks candidates.
	markCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	_, _ = o.Client.MarkPoolPick(markCtx, accountID, InflightTTLSeconds, SoftUsedTTLSeconds, time.Now())
}

func (o PickObserver) ReleasePick(ctx context.Context, accountID string) {
	if o.Client == nil {
		return
	}
	// Use a detached bounded context: request cancellation must not leak inflight.
	bg, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_ = o.Client.ReleaseInflight(bg, accountID)
}
