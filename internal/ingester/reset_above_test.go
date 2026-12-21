package ingester

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReorgTracker_ResetAbove(t *testing.T) {
	tests := []struct {
		name        string
		recorded    []uint32
		maxLedger   uint32
		wantKept    []uint32
		wantDropped []uint32
		wantHighest uint32
	}{
		{
			name:        "drops hashes above the new head and lowers the highest ledger",
			recorded:    []uint32{100, 101, 102, 103},
			maxLedger:   101,
			wantKept:    []uint32{100, 101},
			wantDropped: []uint32{102, 103},
			wantHighest: 101,
		},
		{
			name:        "a head at or above the highest ledger changes nothing",
			recorded:    []uint32{100, 101},
			maxLedger:   105,
			wantKept:    []uint32{100, 101},
			wantHighest: 101,
		},
		{
			name:        "a head below every ledger clears the tracker",
			recorded:    []uint32{100, 101},
			maxLedger:   50,
			wantDropped: []uint32{100, 101},
			wantHighest: 50,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rt := NewReorgTracker(64)
			for _, l := range tc.recorded {
				rt.RecordLedgerHash(l, "hash")
			}

			rt.ResetAbove(tc.maxLedger)

			for _, l := range tc.wantKept {
				_, ok := rt.LookupLedgerHash(l)
				assert.True(t, ok, "ledger %d should still be tracked", l)
			}
			for _, l := range tc.wantDropped {
				_, ok := rt.LookupLedgerHash(l)
				assert.False(t, ok, "ledger %d should have been dropped", l)
			}
			assert.Equal(t, tc.wantHighest, rt.HighestLedger())
		})
	}
}

func TestReorgTracker_ResetAbove_NilTrackerIsANoOp(t *testing.T) {
	var rt *ReorgTracker
	assert.NotPanics(t, func() { rt.ResetAbove(10) })
	assert.Equal(t, uint32(0), rt.HighestLedger())
}
