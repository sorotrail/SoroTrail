package store

import (
	"embed"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCountEmbeddedClickHouseMigrations(t *testing.T) {
	t.Run("happy path counts embedded .up.sql migrations", func(t *testing.T) {
		entries, err := clickhouseMigrationsFS.ReadDir(clickhouseMigrationsDir)
		require.NoError(t, err)

		upFiles := 0
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".up.sql") {
				upFiles++
			}
		}

		count, err := CountEmbeddedClickHouseMigrations()
		require.NoError(t, err)
		assert.Greater(t, count, 0, "there must be embedded ClickHouse migrations to count")
		assert.Equal(t, upFiles, count, "the count must match the embedded .up.sql files")

		migrations, err := loadClickHouseMigrations()
		require.NoError(t, err)
		assert.Equal(t, len(migrations), count,
			"the count must match what loadClickHouseMigrations returns")
	})

	t.Run("error path surfaces embedded FS read failure", func(t *testing.T) {
		original := clickhouseMigrationsFS
		t.Cleanup(func() { clickhouseMigrationsFS = original })
		clickhouseMigrationsFS = embed.FS{}

		count, err := CountEmbeddedClickHouseMigrations()
		require.Error(t, err)
		assert.Zero(t, count)
		assert.Contains(t, err.Error(), "reading embedded clickhouse migrations")
	})
}
