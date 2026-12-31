package store

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestAdvisoryLockKey(t *testing.T) {
	t.Run("deterministic FNV-1a 64-bit values", func(t *testing.T) {
		cases := []struct {
			name   string
			rpcURL string
			want   int64
		}{
			{name: "empty string", rpcURL: "", want: -3750763034362895579},
			{name: "stellar testnet", rpcURL: "https://soroban-testnet.stellar.org", want: 6027119922736733821},
			{name: "stellar mainnet", rpcURL: "https://mainnet.stellar.org", want: 669854827113226345},
			{name: "local node", rpcURL: "http://localhost:8000", want: 3307581407618914546},
			{name: "high-bit hash folds to negative int64", rpcURL: "https://rpc0.example.org", want: -9073384964888582765},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got := AdvisoryLockKey(tc.rpcURL)
				assert.Equal(t, tc.want, got)
				assert.Equal(t, got, AdvisoryLockKey(tc.rpcURL), "key must be stable across calls")
			})
		}
	})

	t.Run("distinct RPC URLs produce distinct keys", func(t *testing.T) {
		urls := []string{
			"",
			"https://soroban-testnet.stellar.org",
			"https://mainnet.stellar.org",
			"http://localhost:8000",
			"https://soroban-testnet.stellar.org/",
		}

		seen := make(map[int64]string, len(urls))
		for _, u := range urls {
			key := AdvisoryLockKey(u)
			if prev, ok := seen[key]; ok {
				t.Fatalf("collision between %q and %q for key %d", prev, u, key)
			}
			seen[key] = u
		}
	})
}
