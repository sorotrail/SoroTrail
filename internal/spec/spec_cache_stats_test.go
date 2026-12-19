package spec

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/store"
)

func TestCache_SpecCacheStats(t *testing.T) {
	tests := []struct {
		name string
		seed func(t *testing.T, c *Cache, clock *fakeClock)
		want store.SpecCacheStats
	}{
		{
			name: "fresh cache reports zeroed metrics",
			want: store.SpecCacheStats{},
		},
		{
			name: "mirrors every cache counter",
			seed: func(t *testing.T, c *Cache, clock *fakeClock) {
				t.Helper()
				ctx := context.Background()
				for _, h := range []string{"hash-a", "hash-b", "hash-c", "hash-d", "hash-e"} {
					require.NoError(t, c.Set(ctx, newTestSpec(h, "C"+h)))
				}

				// Four hits while hash-a is still fresh.
				for i := 0; i < 4; i++ {
					require.NotNil(t, c.Get("hash-a"))
				}
				// Two plain misses for an unknown hash.
				require.Nil(t, c.Get("hash-missing"))
				require.Nil(t, c.Get("hash-missing"))

				// Past the TTL, hash-b is evicted as both an expiry and a miss.
				clock.Advance(DefaultSpecTTL + time.Second)
				require.Nil(t, c.Get("hash-b"))

				// Explicit invalidations evict hash-c and hash-d.
				c.Invalidate("hash-c")
				c.Invalidate("hash-d")
			},
			// hash-a (stale, never re-read) and hash-e remain in memory.
			want: store.SpecCacheStats{
				CachedSpecs:   2,
				Hits:          4,
				Misses:        3,
				Fetches:       5,
				Expiries:      1,
				Invalidations: 2,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fakeClock{t: time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)}
			c := NewCache(nil, WithClock(clock.Now))
			if tc.seed != nil {
				tc.seed(t, c, clock)
			}

			snapshot := c.SpecCacheStats()
			assert.Equal(t, tc.want, snapshot)

			// The returned value is a snapshot for JSON rendering: later
			// cache activity must not leak into it.
			_ = c.Get("hash-after-snapshot")
			assert.Equal(t, tc.want, snapshot, "a returned snapshot must not change with later cache activity")
		})
	}
}
