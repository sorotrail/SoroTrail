package ingester

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/rpc"
)

func TestIngester_SetArchiveBoundary(t *testing.T) {
	errArchive := errors.New("archive unreachable")
	tests := []struct {
		name    string
		static  uint32
		fn      ArchiveBoundaryFunc
		want    uint32
		wantErr error
	}{
		{
			name:   "no callback keeps the static boundary",
			static: 120,
			want:   120,
		},
		{
			name:   "a higher dynamic boundary wins",
			static: 120,
			fn:     func(context.Context) (uint32, error) { return 150, nil },
			want:   150,
		},
		{
			name:   "a lower dynamic boundary never lowers the static one",
			static: 120,
			fn:     func(context.Context) (uint32, error) { return 90, nil },
			want:   120,
		},
		{
			name:    "a failing callback surfaces its error",
			static:  120,
			fn:      func(context.Context) (uint32, error) { return 0, errArchive },
			wantErr: errArchive,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			client := &mockRPC{
				health: rpc.Health{Status: "healthy", LatestLedger: 200, OldestLedger: 1},
			}
			ing := newTestIngester(client, newMockStore(), Options{ReorgConfirmationWindow: 64})
			ing.SetArchivedThroughLedger(tc.static)
			ing.SetArchiveBoundary(tc.fn)

			got, err := ing.resolveArchivedBoundary(context.Background())
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestIngester_SetArchiveBoundary_GuardsReorgs(t *testing.T) {
	client := &mockRPC{
		health: rpc.Health{Status: "healthy", LatestLedger: 200, OldestLedger: 1},
	}
	ing := newTestIngester(client, newMockStore(), Options{ReorgConfirmationWindow: 64})
	ing.SetArchiveBoundary(func(context.Context) (uint32, error) { return 120, nil })

	_, err := ing.HandleReorgRange(context.Background(), client, 115, 125, 200)
	require.ErrorIs(t, err, ErrReorgTouchesArchivedRange)
}
