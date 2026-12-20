package ingester

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestReorgTracker_HighestLedger covers the happy path (the highest recorded
// ledger wins, independent of recording order) and the guard paths (fresh
// tracker, nil tracker, rejected zero/empty records).
func TestReorgTracker_HighestLedger(t *testing.T) {
	tests := []struct {
		name     string
		recorded []uint32
		hashes   []string
		want     uint32
	}{
		{
			name: "a fresh tracker reports zero",
			want: 0,
		},
		{
			name:     "the highest ledger is reported",
			recorded: []uint32{10, 12, 11},
			hashes:   []string{"h10", "h12", "h11"},
			want:     12,
		},
		{
			name:     "a lower ledger does not lower the highest ledger",
			recorded: []uint32{20, 5},
			hashes:   []string{"h20", "h5"},
			want:     20,
		},
		{
			name:     "re-recording the same ledger keeps the highest ledger",
			recorded: []uint32{7, 7},
			hashes:   []string{"h7-a", "h7-b"},
			want:     7,
		},
		{
			name:     "a zero ledger is ignored",
			recorded: []uint32{0},
			hashes:   []string{"h0"},
			want:     0,
		},
		{
			name:     "an empty hash is ignored",
			recorded: []uint32{9},
			hashes:   []string{""},
			want:     0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rt := NewReorgTracker(64)
			for i, ledger := range tc.recorded {
				rt.RecordLedgerHash(ledger, tc.hashes[i])
			}
			assert.Equal(t, tc.want, rt.HighestLedger())
		})
	}
}

// TestReorgTracker_HighestLedger_NilTrackerIsZero covers the nil-receiver
// guard: callers must get zero instead of a panic.
func TestReorgTracker_HighestLedger_NilTrackerIsZero(t *testing.T) {
	var rt *ReorgTracker
	assert.Equal(t, uint32(0), rt.HighestLedger())
}
