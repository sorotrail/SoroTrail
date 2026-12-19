package pruner

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/store"
)

func TestPruner_WithLagController(t *testing.T) {
	tests := []struct {
		name          string
		controller    LagYieldController
		wantDeleted   int64
		wantLagYields uint64
	}{
		{
			name:          "a lagging controller makes the sweep yield",
			controller:    &stubLagYieldController{yield: true, reason: "ingest_lagging"},
			wantDeleted:   0,
			wantLagYields: 1,
		},
		{
			name:        "a controller that does not yield lets the sweep run",
			controller:  &stubLagYieldController{yield: false},
			wantDeleted: 2,
		},
		{
			name:        "a nil controller disables lag backpressure",
			controller:  nil,
			wantDeleted: 2,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ms := newMockStore()
			now := time.Now()
			_, err := ms.UpsertEvents(context.Background(), []store.Event{
				{ID: "e1", Ledger: 1, CreatedAt: now},
				{ID: "e2", Ledger: 2, CreatedAt: now},
			})
			require.NoError(t, err)
			ms.setIngestionState(100)

			p := New(ms, slog.Default(), Options{MinLedger: 50, BatchSize: 10})
			assert.Same(t, p, p.WithLagController(tc.controller), "WithLagController should return its receiver for chaining")

			deleted, err := p.pruneOnce(context.Background())
			require.NoError(t, err)
			assert.Equal(t, tc.wantDeleted, deleted)
			assert.Equal(t, tc.wantLagYields, p.Metrics().LagYields)
		})
	}
}

func TestPruner_WithLagController_ReplacesTheOptionsController(t *testing.T) {
	ms := newMockStore()
	_, err := ms.UpsertEvents(context.Background(), []store.Event{
		{ID: "e1", Ledger: 1, CreatedAt: time.Now()},
	})
	require.NoError(t, err)
	ms.setIngestionState(100)

	p := New(ms, slog.Default(), Options{
		MinLedger:     50,
		BatchSize:     10,
		LagController: &stubLagYieldController{yield: true, reason: "ingest_lagging"},
	}).WithLagController(&stubLagYieldController{yield: false})

	deleted, err := p.pruneOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
	assert.Zero(t, p.Metrics().LagYields)
}
