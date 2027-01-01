package pruner

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sorotrail/sorotrail/internal/archive"
	"github.com/sorotrail/sorotrail/internal/requestid"
)

func TestNewWithArchiver(t *testing.T) {
	log := slog.New(slog.NewTextHandler(nopWriter{}, nil))

	t.Run("applies defaults and preserves configured options", func(t *testing.T) {
		cases := []struct {
			name string
			opts Options
			want Options
		}{
			{
				name: "zero options get defaults",
				opts: Options{},
				want: Options{
					BatchSize: DefaultBatchSize,
					Pause:     DefaultPause,
					Interval:  DefaultInterval,
				},
			},
			{
				name: "non-positive values get defaults",
				opts: Options{BatchSize: -5, Pause: -time.Second, Interval: -time.Minute},
				want: Options{
					BatchSize: DefaultBatchSize,
					Pause:     DefaultPause,
					Interval:  DefaultInterval,
				},
			},
			{
				name: "explicit values and policies pass through",
				opts: Options{
					MaxAge:             24 * time.Hour,
					MinLedger:          42,
					BatchSize:          10,
					Pause:              5 * time.Millisecond,
					Interval:           2 * time.Minute,
					ArchiveBeforePrune: true,
					DryRun:             true,
				},
				want: Options{
					MaxAge:             24 * time.Hour,
					MinLedger:          42,
					BatchSize:          10,
					Pause:              5 * time.Millisecond,
					Interval:           2 * time.Minute,
					ArchiveBeforePrune: true,
					DryRun:             true,
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				st := newMockStore()
				p := NewWithArchiver(st, log, tc.opts, nil)
				require.NotNil(t, p)
				assert.Same(t, st, p.store)
				assert.Equal(t, tc.want, p.opts)
				assert.Nil(t, p.arch)
				assert.Equal(t, tc.want.MaxAge > 0 || tc.want.MinLedger > 0, p.Enabled())
			})
		}
	})

	t.Run("nil archiver behaves identically to New", func(t *testing.T) {
		st := newMockStore()
		opts := Options{MinLedger: 5}
		without := New(st, log, opts)
		explicit := NewWithArchiver(st, log, opts, nil)

		assert.Equal(t, without.opts, explicit.opts)
		assert.Equal(t, without.Enabled(), explicit.Enabled())
		assert.Same(t, without.store, explicit.store)
		assert.Nil(t, explicit.arch)
	})

	t.Run("non-nil archiver is wired onto the pruner", func(t *testing.T) {
		st := newMockStore()
		arch := &archive.Archiver{}
		p := NewWithArchiver(st, log, Options{MinLedger: 1, ArchiveBeforePrune: true}, arch)

		assert.Same(t, arch, p.arch)
		assert.True(t, p.opts.ArchiveBeforePrune)
	})

	t.Run("logger is enriched with component and job correlation", func(t *testing.T) {
		var buf bytes.Buffer
		base := slog.New(slog.NewJSONHandler(&buf, nil))
		p := NewWithArchiver(newMockStore(), base, Options{}, nil)
		require.NotNil(t, p.log)

		p.log.Info("probe")
		var line map[string]any
		require.NoError(t, json.Unmarshal(buf.Bytes(), &line))
		assert.Equal(t, "pruner", line["component"])
		assert.Equal(t, requestid.JobPruner, line[requestid.Field])
	})

	t.Run("nil logger panics", func(t *testing.T) {
		assert.Panics(t, func() {
			NewWithArchiver(newMockStore(), nil, Options{}, nil)
		})
	})
}
