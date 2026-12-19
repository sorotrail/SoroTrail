package spec

import (
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestWithLogger(t *testing.T) {
	custom := slog.New(slog.NewTextHandler(io.Discard, nil))

	tests := []struct {
		name          string
		log           *slog.Logger
		wantLog       *slog.Logger
		wantEffective *slog.Logger
	}{
		{
			name:          "installs the supplied logger",
			log:           custom,
			wantLog:       custom,
			wantEffective: custom,
		},
		{
			name:          "nil logger falls back to the default logger",
			log:           nil,
			wantLog:       nil,
			wantEffective: slog.Default(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cache := NewCache(nil, WithLogger(tc.log))

			if tc.wantLog == nil {
				assert.Nil(t, cache.log, "a nil logger must stay nil on the cache")
			} else {
				assert.Same(t, tc.wantLog, cache.log, "the cache must hold the exact logger it was given")
			}
			assert.Same(t, tc.wantEffective, cache.logger(),
				"diagnostics must use the supplied logger, or the default when none was set")
		})
	}
}
