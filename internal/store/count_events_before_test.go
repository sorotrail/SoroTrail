package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClickHouse_CountEventsBefore(t *testing.T) {
	ctx := context.Background()

	t.Run("happy path builds bounded retention query", func(t *testing.T) {
		beforeTime := time.Date(2026, 5, 1, 12, 30, 45, 250_000_000, time.UTC)

		cases := []struct {
			name       string
			maxLedger  int64
			beforeTime time.Time
			limit      int
			wantQuery  string
		}{
			{
				name:      "ledger bound only",
				maxLedger: 1000,
				limit:     50,
				wantQuery: "SELECT count(*) FROM (SELECT id FROM events WHERE ledger < 1000 LIMIT 50) sub FORMAT TabSeparated",
			},
			{
				name:       "ledger and created_at bounds",
				maxLedger:  2000,
				beforeTime: beforeTime,
				limit:      25,
				wantQuery:  "SELECT count(*) FROM (SELECT id FROM events WHERE ledger < 2000 AND created_at < '2026-05-01 12:30:45.250' LIMIT 25) sub FORMAT TabSeparated",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				fake := newClickHouseTestServer(t, func(string) string { return "5\n" })

				got, err := fake.store.CountEventsBefore(ctx, tc.maxLedger, tc.beforeTime, tc.limit)
				require.NoError(t, err)
				assert.Equal(t, int64(5), got)
				assert.Equal(t, tc.wantQuery, fake.lastQuery(t))
			})
		}
	})

	t.Run("non-positive limit short-circuits without querying", func(t *testing.T) {
		fake := newClickHouseTestServer(t, func(string) string {
			t.Error("server must not be queried for a non-positive limit")
			return "0\n"
		})

		for _, limit := range []int{0, -1, -100} {
			got, err := fake.store.CountEventsBefore(ctx, 1000, time.Time{}, limit)
			require.NoError(t, err)
			assert.Zero(t, got)
		}

		fake.mu.Lock()
		queries := len(fake.queries)
		fake.mu.Unlock()
		assert.Zero(t, queries, "non-positive limits must not issue a ClickHouse request")
	})

	t.Run("error path wraps malformed scalar response", func(t *testing.T) {
		fake := newClickHouseTestServer(t, func(string) string { return "not-a-number\n" })

		_, err := fake.store.CountEventsBefore(ctx, 1234, time.Time{}, 10)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "counting events before ledger 1234")
		assert.Contains(t, err.Error(), "parsing scalar result")
	})
}
