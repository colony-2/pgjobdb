//go:build pgjobdb_native_probe

package pgjobdb

import (
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPostgresWorkHintReadDoesNotPoisonTransaction(t *testing.T) {
	dsn := os.Getenv("PGJOBDB_READY_WORK_TEST_DSN")
	require.NotEmpty(t, dsn, "use a disposable PostgreSQL server")
	ctx := t.Context()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TEMP TABLE test_hint_read (value int) ON COMMIT DROP`)
	require.NoError(t, err)
	require.False(t, optionalHintRead(ctx, tx, func() error {
		_, err := tx.ExecContext(ctx, `SELECT 1 / 0`)
		return err
	}))
	_, err = tx.ExecContext(ctx, `INSERT INTO test_hint_read VALUES (42)`)
	require.NoError(t, err)
	var saved int
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT value FROM test_hint_read`).Scan(&saved))
	require.Equal(t, 42, saved)
	require.NoError(t, tx.Commit())
}
