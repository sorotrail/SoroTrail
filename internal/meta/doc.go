// Package meta resolves a contract's token metadata (name, symbol and
// decimals) over RPC and caches the result, including the negative answer for
// contracts that are not tokens. Its helpers cover serving from the cache,
// falling back to a cached entry when the RPC fails, and collapsing concurrent
// lookups of one contract into a single fetch.
package meta
