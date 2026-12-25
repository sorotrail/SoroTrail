package store

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// idempotencyUnsupportedStore embeds a nil Store so it satisfies Store without
// implementing IdempotencyStore, exercising the wrappers' unsupported paths.
type idempotencyUnsupportedStore struct {
	Store
}

func TestDeleteIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

	newSQLiteWithSingleConn := func(t *testing.T) *SQLite {
		t.Helper()
		st := newSQLiteStore(t).(*SQLite)
		st.db.SetMaxOpenConns(1)
		return st
	}

	backends := []struct {
		name     string
		newStore func(t *testing.T) IdempotencyStore
	}{
		{name: "sqlite", newStore: func(t *testing.T) IdempotencyStore { return newSQLiteWithSingleConn(t) }},
		{name: "memory", newStore: func(*testing.T) IdempotencyStore { return NewMemoryIdempotencyStore() }},
		{name: "guarded", newStore: func(t *testing.T) IdempotencyStore {
			return NewGuardedStore(newSQLiteWithSingleConn(t), GuardedStoreOptions{}).(IdempotencyStore)
		}},
		{name: "tracing", newStore: func(t *testing.T) IdempotencyStore {
			return NewTracingStore(newSQLiteWithSingleConn(t), nil).(IdempotencyStore)
		}},
	}

	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			st := backend.newStore(t)
			recA := IdempotencyRecord{
				TenantID:     "tenant:a",
				Key:          "shared-key",
				RequestHash:  HashIdempotencyRequest("POST", "/subscriptions", []byte(`{"tenant":"a"}`)),
				Method:       "POST",
				Path:         "/subscriptions",
				StatusCode:   201,
				ContentType:  "application/json",
				ResponseBody: []byte(`{"ok":true}`),
				CreatedAt:    now,
				ExpiresAt:    now.Add(DefaultIdempotencyTTL),
			}
			recB := recA
			recB.TenantID = "tenant:b"
			recB.RequestHash = HashIdempotencyRequest("POST", "/subscriptions", []byte(`{"tenant":"b"}`))

			for _, rec := range []IdempotencyRecord{recA, recB} {
				outcome, _, err := st.ClaimIdempotencyKey(ctx, rec, now)
				require.NoError(t, err)
				require.Equal(t, IdempotencyStarted, outcome)
				require.NoError(t, st.CompleteIdempotencyKey(ctx, rec))
			}

			// Happy path: deleting tenant A's key removes only that tenant's record.
			require.NoError(t, st.DeleteIdempotencyKey(ctx, recA.TenantID, recA.Key))

			_, err := st.GetIdempotencyKey(ctx, recA.TenantID, recA.Key, now.Add(time.Second))
			assert.ErrorIs(t, err, ErrNotFound)

			gotB, err := st.GetIdempotencyKey(ctx, recB.TenantID, recB.Key, now.Add(time.Second))
			require.NoError(t, err)
			assert.Equal(t, recB.TenantID, gotB.TenantID)
			assert.Equal(t, recB.ResponseBody, gotB.ResponseBody)

			// Deleting an already absent key is a no-op, not an error.
			require.NoError(t, st.DeleteIdempotencyKey(ctx, recA.TenantID, recA.Key))
		})
	}

	t.Run("error paths", func(t *testing.T) {
		t.Run("sqlite returns wrapped error when the database is closed", func(t *testing.T) {
			st := newSQLiteWithSingleConn(t)
			require.NoError(t, st.db.Close())

			err := st.DeleteIdempotencyKey(ctx, "tenant:a", "shared-key")
			require.Error(t, err)
			assert.Contains(t, err.Error(), "deleting sqlite idempotency key")
		})

		t.Run("guarded store returns ErrUnsupported without idempotency backend", func(t *testing.T) {
			guarded := NewGuardedStore(&idempotencyUnsupportedStore{}, GuardedStoreOptions{}).(IdempotencyStore)
			err := guarded.DeleteIdempotencyKey(ctx, "tenant:a", "shared-key")
			require.ErrorIs(t, err, ErrUnsupported)
		})

		t.Run("tracing store returns ErrUnsupported without idempotency backend", func(t *testing.T) {
			traced := NewTracingStore(&idempotencyUnsupportedStore{}, nil).(IdempotencyStore)
			err := traced.DeleteIdempotencyKey(ctx, "tenant:a", "shared-key")
			require.ErrorIs(t, err, ErrUnsupported)
		})
	})
}
