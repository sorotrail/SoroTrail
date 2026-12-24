package graphql

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandler_DeletePersistedOperation(t *testing.T) {
	const queryDoc = `query DeletePersisted { contracts { totalCount } }`

	t.Run("happy path deletes existing operation and persists removal", func(t *testing.T) {
		manifestPath := filepath.Join(t.TempDir(), "persisted-ops.json")
		h := newPersistedTestHandler(t, &stubStore{}, WithPersistedOperationsFile(manifestPath))

		op, err := h.RegisterPersistedOperation("", queryDoc)
		require.NoError(t, err)
		require.Len(t, h.ListPersistedOperations(), 1)

		deleted, err := h.DeletePersistedOperation(op.ID)
		require.NoError(t, err)
		assert.True(t, deleted)

		_, found := h.PersistedRegistry().Get(op.ID)
		assert.False(t, found)
		assert.Empty(t, h.ListPersistedOperations())

		// Removal is persisted to the manifest and survives a reload.
		reloaded := newPersistedTestHandler(t, &stubStore{}, WithPersistedOperationsFile(manifestPath))
		assert.Empty(t, reloaded.ListPersistedOperations())
	})

	t.Run("table-driven ID handling", func(t *testing.T) {
		cases := []struct {
			name          string
			mutateID      func(string) string
			wantDeleted   bool
			wantRemaining int
		}{
			{
				name:          "existing ID",
				mutateID:      func(id string) string { return id },
				wantDeleted:   true,
				wantRemaining: 0,
			},
			{
				name:          "ID is normalized (uppercase and surrounding whitespace)",
				mutateID:      func(id string) string { return "  " + strings.ToUpper(id) + "  " },
				wantDeleted:   true,
				wantRemaining: 0,
			},
			{
				name:          "unknown ID reports false without error",
				mutateID:      func(string) string { return strings.Repeat("a", 64) },
				wantDeleted:   false,
				wantRemaining: 1,
			},
			{
				name:          "empty ID reports false without error",
				mutateID:      func(string) string { return "   " },
				wantDeleted:   false,
				wantRemaining: 1,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				h := newPersistedTestHandler(t, &stubStore{})
				op, err := h.RegisterPersistedOperation("", queryDoc)
				require.NoError(t, err)

				deleted, delErr := h.DeletePersistedOperation(tc.mutateID(op.ID))
				require.NoError(t, delErr)
				assert.Equal(t, tc.wantDeleted, deleted)

				remaining := h.ListPersistedOperations()
				require.Len(t, remaining, tc.wantRemaining)
				if !tc.wantDeleted {
					assert.Equal(t, op.ID, remaining[0].ID)
				}
			})
		}
	})

	t.Run("error path keeps operation when manifest write fails", func(t *testing.T) {
		dir := t.TempDir()
		manifestDir := filepath.Join(dir, "nested")
		require.NoError(t, os.MkdirAll(manifestDir, 0o700))
		manifestPath := filepath.Join(manifestDir, "persisted-ops.json")

		h := newPersistedTestHandler(t, &stubStore{}, WithPersistedOperationsFile(manifestPath))
		op, err := h.RegisterPersistedOperation("", queryDoc)
		require.NoError(t, err)

		// Remove the manifest directory so the atomic rewrite in saveLocked fails.
		require.NoError(t, os.RemoveAll(manifestDir))

		deleted, delErr := h.DeletePersistedOperation(op.ID)
		require.Error(t, delErr)
		assert.False(t, deleted)

		ops := h.ListPersistedOperations()
		require.Len(t, ops, 1)
		assert.Equal(t, op.ID, ops[0].ID)
	})
}
