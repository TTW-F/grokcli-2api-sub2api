package redis

import "testing"

func TestRuntimeQualityPenaltyNeedsConfidence(t *testing.T) {
	low := runtimeQualityPenalty(RuntimeQuality{ErrorEWMA: 1, TTFTEWMA: 12000, Samples: 1})
	high := runtimeQualityPenalty(RuntimeQuality{ErrorEWMA: 1, TTFTEWMA: 12000, Samples: 5})
	if low <= 0 || high <= low {
		t.Fatalf("penalties low=%d high=%d", low, high)
	}
	if got := runtimeQualityPenalty(RuntimeQuality{}); got != 0 {
		t.Fatalf("empty quality penalty=%d", got)
	}
}
