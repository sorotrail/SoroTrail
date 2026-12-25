package graphql

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCheckComplexityWithVariables pins the variable-aware complexity check:
// runtime variable values scale connection costs through queries.PageCost
// (25 per started 50-row page), so the same document passes or fails depending
// on the requested page size.
func TestCheckComplexityWithVariables(t *testing.T) {
	const query = `query Events($first: Int) { events(first: $first) { edges { node { id } } } }`

	tests := []struct {
		name      string
		query     string
		vars      map[string]any
		wantErr   string
		wantNoErr bool
	}{
		{
			name:      "happy path: nil variables use the default one-page connection cost",
			query:     query,
			vars:      nil,
			wantNoErr: true,
		},
		{
			name:      "happy path: small first variable stays within the limit",
			query:     query,
			vars:      map[string]any{"first": 100},
			wantNoErr: true,
		},
		{
			name:      "happy path: page object variable is honoured",
			query:     `query Events($page: EventsPage) { events(page: $page) { totalCount } }`,
			vars:      map[string]any{"page": map[string]any{"first": 100}},
			wantNoErr: true,
		},
		{
			name:  "error path: oversized first variable exceeds the limit",
			query: query,
			vars:  map[string]any{"first": 4000},
			// events(25 * ceil(4000/50) = 2000) + edges(1) + node(1) + id(1) + operation(5) = 2008.
			wantErr: "query complexity 2008 exceeds complexity limit 1000",
		},
		{
			name:  "error path: high page sizes on multiple connections exceed the limit",
			query: `query Events($first: Int) { events(first: $first) { totalCount } contracts(first: $first) { totalCount } }`,
			vars:  map[string]any{"first": 1000},
			// events(500) + totalCount(1) + contracts(500) + totalCount(1) + operation(5) = 1007.
			wantErr: "query complexity 1007 exceeds complexity limit 1000",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			op := parseOp(t, tt.query)
			err := CheckComplexityWithVariables(op, tt.vars)
			if tt.wantNoErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.EqualError(t, err, tt.wantErr)
		})
	}
}
