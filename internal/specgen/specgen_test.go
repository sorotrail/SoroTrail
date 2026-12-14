package specgen

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOrderedMap_MarshalJSON(t *testing.T) {
	htmlValue := `https://example.com/spec?a=1&b=2 <ok>`

	tests := []struct {
		name    string
		m       *orderedMap
		want    string
		wantErr string
	}{
		{
			name: "preserves authored key order",
			m: &orderedMap{
				keys: []string{"paths", "info", "openapi"},
				values: map[string]any{
					"paths":   map[string]any{"b": 2},
					"info":    "title",
					"openapi": "3.0.0",
				},
			},
			want: `{"paths":{"b":2},"info":"title","openapi":"3.0.0"}`,
		},
		{
			name: "recurses into nested ordered maps",
			m: &orderedMap{
				keys: []string{"outer"},
				values: map[string]any{
					"outer": &orderedMap{
						keys:   []string{"z", "a"},
						values: map[string]any{"z": 1, "a": 2},
					},
				},
			},
			want: `{"outer":{"z":1,"a":2}}`,
		},
		{
			name: "leaves HTML characters unescaped",
			m: &orderedMap{
				keys:   []string{"url"},
				values: map[string]any{"url": htmlValue},
			},
			want: `{"url":"` + htmlValue + `"}`,
		},
		{
			name: "empty map",
			m:    &orderedMap{},
			want: `{}`,
		},
		{
			name: "returns an error for unsupported value types",
			m: &orderedMap{
				keys:   []string{"ok", "bad"},
				values: map[string]any{"ok": "fine", "bad": func() {}},
			},
			wantErr: "unsupported type",
		},
		{
			name: "returns an error for non-finite floats",
			m: &orderedMap{
				keys:   []string{"ratio"},
				values: map[string]any{"ratio": math.Inf(1)},
			},
			wantErr: "unsupported value",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.m.MarshalJSON()
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				assert.Nil(t, got)
				return
			}

			require.NoError(t, err)
			assert.Equal(t, tc.want, string(got))
			assert.True(t, json.Valid(got), "MarshalJSON must return a complete, valid JSON document")
		})
	}
}
