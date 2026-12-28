package store

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

func countRefsForEvent(t *testing.T, st *SQLite, eventID string) int {
	t.Helper()
	var n int
	require.NoError(t, st.db.QueryRow(
		`SELECT COUNT(*) FROM event_addresses WHERE event_id = ?`, eventID,
	).Scan(&n))
	return n
}

func TestSQLite_DeleteAddressRefsByEventIDs(t *testing.T) {
	ctx := context.Background()

	t.Run("happy path deletes matching event refs only", func(t *testing.T) {
		st := newSQLiteStore(t).(*SQLite)
		st.db.SetMaxOpenConns(1)

		require.NoError(t, st.UpsertAddressRefs(ctx, []AddressRef{
			{Address: "G_ALPHA", EventID: "ev-1", Role: "topic"},
			{Address: "G_BETA", EventID: "ev-1", Role: "value"},
			{Address: "G_GAMMA", EventID: "ev-2", Role: "topic"},
			{Address: "G_DELTA", EventID: "ev-3", Role: "topic"},
		}))

		deleted, err := st.DeleteAddressRefsByEventIDs(ctx, []string{"ev-1", "ev-3"})
		require.NoError(t, err)
		assert.Equal(t, int64(3), deleted)

		assert.Equal(t, 0, countRefsForEvent(t, st, "ev-1"))
		assert.Equal(t, 1, countRefsForEvent(t, st, "ev-2"))
		assert.Equal(t, 0, countRefsForEvent(t, st, "ev-3"))

		// Re-running with already-deleted IDs is a no-op.
		deleted, err = st.DeleteAddressRefsByEventIDs(ctx, []string{"ev-1", "ev-3"})
		require.NoError(t, err)
		assert.Zero(t, deleted)
	})

	t.Run("edge and error paths", func(t *testing.T) {
		st := newSQLiteStore(t).(*SQLite)
		st.db.SetMaxOpenConns(1)

		// Empty input short-circuits with no error.
		deleted, err := st.DeleteAddressRefsByEventIDs(ctx, nil)
		require.NoError(t, err)
		assert.Zero(t, deleted)

		// Unknown IDs report zero rows without error.
		deleted, err = st.DeleteAddressRefsByEventIDs(ctx, []string{"missing"})
		require.NoError(t, err)
		assert.Zero(t, deleted)

		// Missing event_addresses table is treated as zero deleted rows.
		bareDB, dbErr := sql.Open("sqlite", ":memory:")
		require.NoError(t, dbErr)
		t.Cleanup(func() { _ = bareDB.Close() })
		bare := NewSQLite(bareDB)
		deleted, err = bare.DeleteAddressRefsByEventIDs(ctx, []string{"ev-1"})
		require.NoError(t, err)
		assert.Zero(t, deleted)

		// Closed database surfaces the wrapped error.
		require.NoError(t, st.db.Close())
		_, err = st.DeleteAddressRefsByEventIDs(ctx, []string{"ev-1"})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "deleting address refs by event IDs")
	})
}
