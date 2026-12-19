package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)

	t.Run("happy path returns the stored record", func(t *testing.T) {
		st := NewMemoryIdempotencyStore()
		rec := IdempotencyRecord{
			TenantID:     "tenant:1",
			Key:          "key-001",
			RequestHash:  HashIdempotencyRequest("POST", "/subscriptions", []byte(`{}`)),
			Method:       "POST",
			Path:         "/subscriptions",
			StatusCode:   201,
			ContentType:  "application/json",
			ResponseBody: []byte(`{"id":42}`),
			CreatedAt:    now,
			ExpiresAt:    now.Add(DefaultIdempotencyTTL),
		}
		_, _, err := st.ClaimIdempotencyKey(ctx, rec, now)
		require.NoError(t, err)
		require.NoError(t, st.CompleteIdempotencyKey(ctx, rec))

		got, err := st.GetIdempotencyKey(ctx, rec.TenantID, rec.Key, now.Add(time.Minute))
		require.NoError(t, err)
		assert.Equal(t, rec.TenantID, got.TenantID)
		assert.Equal(t, rec.Key, got.Key)
		assert.Equal(t, rec.RequestHash, got.RequestHash)
		assert.Equal(t, rec.StatusCode, got.StatusCode)
		assert.Equal(t, rec.ContentType, got.ContentType)
		assert.Equal(t, rec.ResponseBody, got.ResponseBody)
	})

	errorCases := []struct {
		name      string
		seed      bool
		tenantID  string
		key       string
		lookupAt  time.Time
		wantError error
	}{
		{
			name:      "missing key returns not found",
			seed:      false,
			tenantID:  "tenant:1",
			key:       "key-missing",
			lookupAt:  now,
			wantError: ErrNotFound,
		},
		{
			name:      "wrong tenant returns not found",
			seed:      true,
			tenantID:  "tenant:2",
			key:       "key-001",
			lookupAt:  now,
			wantError: ErrNotFound,
		},
		{
			name:      "expired key returns not found",
			seed:      true,
			tenantID:  "tenant:1",
			key:       "key-001",
			lookupAt:  now.Add(DefaultIdempotencyTTL),
			wantError: ErrNotFound,
		},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			st := NewMemoryIdempotencyStore()
			if tc.seed {
				rec := IdempotencyRecord{
					TenantID:    "tenant:1",
					Key:         "key-001",
					RequestHash: HashIdempotencyRequest("POST", "/subscriptions", []byte(`{}`)),
					Method:      "POST",
					Path:        "/subscriptions",
					CreatedAt:   now,
					ExpiresAt:   now.Add(DefaultIdempotencyTTL),
				}
				_, _, err := st.ClaimIdempotencyKey(ctx, rec, now)
				require.NoError(t, err)
				rec.StatusCode = 201
				require.NoError(t, st.CompleteIdempotencyKey(ctx, rec))
			}

			_, err := st.GetIdempotencyKey(ctx, tc.tenantID, tc.key, tc.lookupAt)
			require.True(t, errors.Is(err, tc.wantError), "got %v, want %v", err, tc.wantError)
		})
	}
}
