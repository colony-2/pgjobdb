package installer_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func TestPostgresCellConfigurationFreshInstall(t *testing.T) {
	t.Run("scheduler", func(t *testing.T) {
		withBareDatabase(t, func(ctx context.Context, db *sql.DB) {
			install := installer.Installer{DB: db}
			require.NoError(t, install.Apply(ctx))
			require.NoError(t, install.Apply(ctx))
			connection, err := db.Conn(ctx)
			require.NoError(t, err)
			defer connection.Close()
			_, err = connection.ExecContext(ctx, pgjobdb.SQL)
			require.ErrorContains(t, err, "format 18 is already installed")
			_, err = connection.ExecContext(ctx, "ROLLBACK")
			require.NoError(t, err)
			require.NoError(t, install.Verify(ctx))
			var format int
			var localStore, projectCatalog bool
			const query = `SELECT format_version,to_regclass('pgjobdb.cell_configuration') IS NOT NULL,
to_regclass('public.jobdb_project_catalog') IS NOT NULL FROM pgjobdb.installation WHERE name='pgjobdb'`
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&format, &localStore, &projectCatalog))
			require.Equal(t, installer.FormatVersion, format)
			require.True(t, localStore)
			require.False(t, projectCatalog)
		})
	})
	t.Run("project", func(t *testing.T) {
		runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
			cfg := pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()}
			runtime, err := pgruntime.NewSQLDB(ctx, db, cfg)
			require.NoError(t, err)
			defer runtime.Close(ctx)
			key := seedReopenedConfiguration(t, ctx, runtime)
			require.NoError(t, runtime.Close(ctx))
			reopened, err := pgruntime.NewSQLDB(ctx, db, cfg)
			require.NoError(t, err)
			defer reopened.Close(ctx)
			assertReopenedConfiguration(t, ctx, reopened, key)
		})
	})
	t.Run("reject_missing_store_or_guard", func(t *testing.T) {
		for _, tamper := range []struct{ name, statement, diagnostic string }{
			{"table", `DROP TABLE pgjobdb.cell_configuration`, "missing cell configuration storage"},
			{"constraint", `ALTER TABLE pgjobdb.cell_configuration ALTER COLUMN snapshot DROP NOT NULL`, "invalid cell configuration storage"},
			{"guard", `ALTER TABLE pgjobdb.cell_configuration DISABLE TRIGGER project_admission_row`, "guard bindings changed"},
		} {
			t.Run(tamper.name, func(t *testing.T) {
				runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
					_, err := db.ExecContext(ctx, tamper.statement)
					require.NoError(t, err)
					before := catalogSnapshot(t, ctx, db)
					_, err = pgruntime.NewSQLDB(ctx, db, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
					require.ErrorContains(t, err, tamper.diagnostic)
					require.Equal(t, before, catalogSnapshot(t, ctx, db))
				})
			})
		}
	})
}

func seedReopenedConfiguration(t *testing.T, ctx context.Context, runtime *pgruntime.Runtime) jobdb.JobKey {
	t.Helper()
	ctx = jobdb.WithTenantConfigurationPolicy(ctx, func(tenant string, _ jobdb.TenantConfigurationAction) bool { return tenant == "c2" })
	cell, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: "new-format", Repo: "example.test/new-format"})
	require.NoError(t, err)
	key := jobdb.CellKey{TenantID: "c2", CellID: cell.ID}
	local, err := runtime.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	require.Empty(t, local.Values)
	_, err = runtime.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: "c2", Name: "on-reopen", Value: json.RawMessage(`true`)})
	require.NoError(t, err)
	_, err = runtime.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "on-reopen", Value: json.RawMessage(`false`), ExpectedRevision: local.Revision})
	require.NoError(t, err)
	job, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "c2", JobID: "cell-config-reopen", Cell: cell.Name,
		CellRepo: cell.Repo, JobType: "recipe", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	return job.JobKey
}

func assertReopenedConfiguration(t *testing.T, ctx context.Context, runtime *pgruntime.Runtime, key jobdb.JobKey) {
	t.Helper()
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "recipe"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	snapshot, err := lease.GetConfiguration(ctx)
	require.NoError(t, err)
	require.Equal(t, `false`, string(snapshot.Values["on-reopen"]))
	tenant, err := runtime.GetTenantConfiguration(ctx, key.TenantId)
	require.NoError(t, err)
	require.Equal(t, `true`, string(tenant.Values["on-reopen"]))
	require.NotEqual(t, tenant.Revision, snapshot.Revision)
}
