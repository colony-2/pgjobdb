package installer_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/stretchr/testify/require"
)

func TestStatusViewDriftRejected(t *testing.T) {
	withBareDatabase(t, func(ctx context.Context, db *sql.DB) {
		install := installer.Installer{DB: db}
		require.NoError(t, install.Apply(ctx))
		const view = `SELECT pg_get_viewdef('pgjobdb.jobs_with_status'::regclass)`
		var original string
		require.NoError(t, db.QueryRowContext(ctx, view).Scan(&original))
		const replace = `CREATE OR REPLACE VIEW pgjobdb.jobs_with_status AS `
		changed := strings.Replace(original, "j.last_lease_updated_at", "NULL::timestamptz AS last_lease_updated_at", 1)
		require.NotEqual(t, original, changed)
		_, err := db.ExecContext(ctx, replace+changed)
		require.NoError(t, err)
		var damaged string
		require.NoError(t, db.QueryRowContext(ctx, view).Scan(&damaged))
		require.NotEqual(t, original, damaged)
		require.ErrorContains(t, install.Verify(ctx), "altered status view")
		require.ErrorContains(t, install.Apply(ctx), "altered status view")
		var retained string
		require.NoError(t, db.QueryRowContext(ctx, view).Scan(&retained))
		require.Equal(t, damaged, retained)
		_, err = db.ExecContext(ctx, replace+original)
		require.NoError(t, err)
		require.NoError(t, install.Verify(ctx))
	})
}
