package ingester

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestReorgTracker_CheckTipRegression covers the happy path (no regression,
// equal tip, and a regressed tip) and the guard paths (nil tracker, zero
// ledger) of CheckTipRegression.
func TestReorgTracker_CheckTipRegression(t *testing.T) {
	tests := []struct {
		name       string
		highest    uint32
		latest     uint32
		nilTracker bool
		wantRegres bool
		wantFrom   uint32
		wantTo     uint32
	}{
		{
			name:       "a tip above the highest ledger is not a regression",
			highest:    100,
			latest:     101,
			wantRegres: false,
		},
		{
			name:       "a tip equal to the highest ledger is not a regression",
			highest:    100,
			latest:     100,
			wantRegres: false,
		},
		{
			name:       "a tip below the highest ledger reports the rollback range",
			highest:    105,
			latest:     100,
			wantRegres: true,
			wantFrom:   101,
			wantTo:     105,
		},
		{
			name:       "a one-ledger regression reports a single-ledger range",
			highest:    106,
			latest:     105,
			wantRegres: true,
			wantFrom:   106,
			wantTo:     106,
		},
		{
			name:       "a zero ledger is ignored",
			highest:    100,
			latest:     0,
			wantRegres: false,
		},
		{
			name:       "a nil tracker is not a regression",
			highest:    0,
			latest:     100,
			nilTracker: true,
			wantRegres: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var rt *ReorgTracker
			if !tc.nilTracker {
				rt = NewReorgTracker(64)
				if tc.highest > 0 {
					rt.RecordLedgerHash(tc.highest, "hash")
				}
			}

			regressed, from, to := rt.CheckTipRegression(tc.latest)

			assert.Equal(t, tc.wantRegres, regressed)
			assert.Equal(t, tc.wantFrom, from)
			assert.Equal(t, tc.wantTo, to)
		})
	}
}
