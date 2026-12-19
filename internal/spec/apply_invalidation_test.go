package spec

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCache_ApplyInvalidation(t *testing.T) {
	const contractID = "C-apply"

	seedBoth := func(t *testing.T, c *Cache) {
		t.Helper()
		require.NoError(t, c.Set(context.Background(),
			&ContractSpec{WasmHash: "hash-1", ContractID: contractID}))
		c.Put(overrideKeyPrefix+contractID,
			&ContractSpec{WasmHash: "override", ContractID: contractID})
		require.NotNil(t, c.Get("hash-1"), "the fetched spec must be cached before the invalidation")
		require.NotNil(t, c.Get(overrideKeyPrefix+contractID), "the override must be cached before the invalidation")
	}

	tests := []struct {
		name              string
		seed              func(t *testing.T, c *Cache)
		applyTimes        int
		wantInvalidations uint64
	}{
		{
			name: "evicts the fetched spec and the override",
			seed: seedBoth,
			// One eviction for the spec, one for the override.
			applyTimes:        1,
			wantInvalidations: 2,
		},
		{
			name: "evicts a fetched spec that has no override",
			seed: func(t *testing.T, c *Cache) {
				t.Helper()
				require.NoError(t, c.Set(context.Background(),
					&ContractSpec{WasmHash: "hash-1", ContractID: contractID}))
				require.NotNil(t, c.Get("hash-1"))
			},
			applyTimes:        1,
			wantInvalidations: 1,
		},
		{
			name: "evicts an override that has no fetched spec",
			seed: func(t *testing.T, c *Cache) {
				t.Helper()
				c.Put(overrideKeyPrefix+contractID,
					&ContractSpec{WasmHash: "override", ContractID: contractID})
				require.NotNil(t, c.Get(overrideKeyPrefix+contractID))
			},
			applyTimes:        1,
			wantInvalidations: 1,
		},
		{
			name:              "unknown contract is a no-op",
			applyTimes:        1,
			wantInvalidations: 0,
		},
		{
			name: "repeated calls only count actual evictions",
			seed: seedBoth,
			// The second call finds nothing left, so the counter stays at 2.
			applyTimes:        2,
			wantInvalidations: 2,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewCache(nil)
			cache.Put("hash-other", &ContractSpec{WasmHash: "hash-other", ContractID: "C-other"})
			if tc.seed != nil {
				tc.seed(t, cache)
			}

			for i := 0; i < tc.applyTimes; i++ {
				cache.ApplyInvalidation(contractID)
			}

			assert.Nil(t, cache.Get("hash-1"), "the fetched spec must be evicted")
			assert.Nil(t, cache.Get(overrideKeyPrefix+contractID), "the override must be evicted")
			assert.Equal(t, tc.wantInvalidations, cache.Stats().Invalidations,
				"only actual evictions are counted")
			assert.Equal(t, uint64(0), cache.InvalidationsReceived(),
				"a local invalidation must not count as one received from another replica")
			assert.NotNil(t, cache.Get("hash-other"), "unrelated cache entries must survive")
		})
	}
}
