package graphql

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHandler_ListPersistedOperations(t *testing.T) {
	t.Run("happy path returns registered operations sorted by ID", func(t *testing.T) {
		h := newPersistedTestHandler(t, &stubStore{})

		// A fresh handler exposes an empty, non-nil list.
		initial := h.ListPersistedOperations()
		assert.NotNil(t, initial)
		assert.Empty(t, initial)

		queries := []string{
			`query ListBravo { contracts { totalCount } }`,
			`query ListAlpha { contracts { totalCount } }`,
			`query ListCharlie { contracts { totalCount } }`,
		}
		for _, q := range queries {
			_, err := h.RegisterPersistedOperation("", q)
			require.NoError(t, err)
		}

		ops := h.ListPersistedOperations()
		require.Len(t, ops, len(queries))

		wantIDs := make([]string, 0, len(queries))
		for _, q := range queries {
			wantIDs = append(wantIDs, ComputePersistedID(q))
		}
		sort.Strings(wantIDs)

		gotIDs := make([]string, 0, len(ops))
		for _, op := range ops {
			gotIDs = append(gotIDs, op.ID)
			assert.Equal(t, ComputePersistedID(op.Query), op.ID)
			assert.False(t, op.RegisteredAt.IsZero())
		}
		assert.Equal(t, wantIDs, gotIDs, "operations must be sorted by ID ascending")
		assert.True(t, sort.StringsAreSorted(gotIDs))

		// Mutating the returned slice must not affect the handler's registry.
		ops[0].Query = "query Tampered { contracts { totalCount } }"
		fresh := h.ListPersistedOperations()
		require.Len(t, fresh, len(queries))
		assert.NotEqual(t, "query Tampered { contracts { totalCount } }", fresh[0].Query)

		// Deleting an operation removes it from subsequent lists.
		removed, err := h.DeletePersistedOperation(wantIDs[0])
		require.NoError(t, err)
		assert.True(t, removed)
		afterDelete := h.ListPersistedOperations()
		require.Len(t, afterDelete, len(queries)-1)
		for _, op := range afterDelete {
			assert.NotEqual(t, wantIDs[0], op.ID)
		}
	})

	t.Run("error paths leave the registered list unchanged", func(t *testing.T) {
		h := newPersistedTestHandler(t, &stubStore{})
		validQuery := `query Existing { contracts { totalCount } }`
		valid, err := h.RegisterPersistedOperation("", validQuery)
		require.NoError(t, err)

		badHashQuery := `query Mismatched { contracts { totalCount } }`
		cases := []struct {
			name       string
			suppliedID string
			query      string
		}{
			{
				name:  "malformed GraphQL document",
				query: "query { ",
			},
			{
				name:  "mutation document is rejected",
				query: `mutation DeleteAll { deleteContract(id: "1") }`,
			},
			{
				name:       "hash mismatch",
				suppliedID: "deadbeef",
				query:      badHashQuery,
			},
			{
				name:  "empty query",
				query: "   ",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, regErr := h.RegisterPersistedOperation(tc.suppliedID, tc.query)
				require.Error(t, regErr)

				ops := h.ListPersistedOperations()
				require.Len(t, ops, 1)
				assert.Equal(t, valid.ID, ops[0].ID)
			})
		}

		t.Run("malformed manifest load keeps previous list intact", func(t *testing.T) {
			badManifest := filepath.Join(t.TempDir(), "bad-manifest.json")
			require.NoError(t, os.WriteFile(badManifest, []byte("{not json"), 0o600))

			loadErr := h.LoadPersistedOperationsFile(badManifest)
			require.Error(t, loadErr)

			ops := h.ListPersistedOperations()
			require.Len(t, ops, 1)
			assert.Equal(t, valid.ID, ops[0].ID)
		})
	})
}
