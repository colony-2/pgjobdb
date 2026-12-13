package installer_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func format16Fixture(t *testing.T, ctx context.Context, dsn, layout string) {
	t.Helper()
	path := os.Getenv("PGJOBDB_TEST_FORMAT16_FIXTURE")
	require.NotEmpty(t, path, "build the pinned format-16 producer (installer/testdata/README.md)")
	producer := exec.CommandContext(ctx, path, "-test.run=^TestCreateFormat14Fixture$", "-test.count=1")
	producer.Env = append(os.Environ(), "FIXTURE_DSN="+dsn, "FIXTURE_LAYOUT="+layout)
	output, err := producer.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func retainedFormat16Evidence(t *testing.T, ctx context.Context, db *sql.DB, layout string) map[string]string {
	t.Helper()
	queries := map[string]string{
		"configuration": `SELECT jsonb_agg(to_jsonb(c) ORDER BY tenant_id)::text FROM public.jobdb_configuration c`,
		"cells":         `SELECT jsonb_agg(to_jsonb(c) ORDER BY tenant_id,cell_id)::text FROM pgjobdb.cells c`,
		"jobs":          `SELECT jsonb_agg(to_jsonb(j) ORDER BY tenant_id,job_id)::text FROM pgjobdb.jobs j`,
		"archive":       `SELECT jsonb_agg(to_jsonb(j) ORDER BY tenant_id,job_id)::text FROM pgjobdb.jobs_archive j`,
		"guards": `SELECT coalesce(jsonb_agg(jsonb_build_array(t.oid,t.tgfoid,t.tgenabled,pg_get_triggerdef(t.oid),pg_get_functiondef(t.tgfoid)) ORDER BY t.oid)::text,'[]')
FROM pg_trigger t WHERE tgname IN ('project_admission_row','project_admission_truncate') AND tgrelid IS DISTINCT FROM to_regclass('pgjobdb.cell_configuration')`,
	}
	if layout != "plain" {
		queries["catalog"] = `SELECT row_to_json(p)::text FROM public.jobdb_project_catalog p WHERE singleton=1`
		queries["receipt"] = `SELECT row_to_json(p)::text FROM pgjobdb.project_installation p WHERE singleton=1`
	}
	if layout == "migrated_project" {
		queries["prior_certificate"] = `SELECT row_to_json(p)::text FROM pgjobdb.project_scheduler_upgrade p WHERE singleton=1`
	}
	result := map[string]string{}
	for name, query := range queries {
		var content string
		require.NoError(t, db.QueryRowContext(ctx, query).Scan(&content), "%s", name)
		result[name] = content
	}
	return result
}

func exerciseCellConfigurationUpgrade(t *testing.T, layout string, rollback bool) {
	t.Helper()
	withBareDatabaseDSN(t, func(ctx context.Context, db *sql.DB, dsn string) {
		format16Fixture(t, ctx, dsn, layout)
		installer := installer.Installer{DB: db}
		config := pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()}
		evidence := retainedFormat16Evidence(t, ctx, db, layout)
		var archivedAt int64
		require.NoError(t, db.QueryRowContext(ctx, `SELECT archived_at_ns FROM pgjobdb.cells WHERE tenant_id='c2' AND name='test'`).Scan(&archivedAt))
		require.EqualValues(t, 123456789, archivedAt)
		catalog := catalogSnapshot(t, ctx, db)
		report, err := installer.Preflight(ctx)
		require.NoError(t, err)
		require.True(t, report.Advisory)
		require.Equal(t, []int{16, 17}, report.PhasePath)
		require.ErrorContains(t, installer.Apply(ctx), "offline migration to format 17")
		_, err = pgruntime.NewSQLDB(ctx, db, config)
		require.ErrorContains(t, err, "offline migration to format 17")
		require.Equal(t, catalog, catalogSnapshot(t, ctx, db))
		require.Equal(t, evidence, retainedFormat16Evidence(t, ctx, db, layout))
		reader, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		defer reader.Close()
		if rollback {
			confirmation, err := installer.MigrateWithReport(ctx, failingReportWriter{})
			require.ErrorContains(t, err, "injected report export failure")
			require.False(t, confirmation.Committed)
			require.Equal(t, catalog, catalogSnapshot(t, ctx, reader))
			require.Equal(t, evidence, retainedFormat16Evidence(t, ctx, reader, layout))
		}
		confirmation, err := installer.MigrateWithReport(ctx, io.Discard)
		require.NoError(t, err)
		require.True(t, confirmation.Committed)
		require.Equal(t, 16, confirmation.SourceFormat)
		require.Equal(t, 17, confirmation.TargetFormat)
		require.Equal(t, evidence, retainedFormat16Evidence(t, ctx, reader, layout))
		var replay bytes.Buffer
		confirmation, err = installer.MigrateWithReport(ctx, &replay)
		require.NoError(t, err)
		require.True(t, confirmation.Committed)
		require.NoError(t, json.Unmarshal(replay.Bytes(), &report))
		require.True(t, report.NoOp)
		if layout == "plain" {
			require.Error(t, projects.Verify(ctx, reader))
			adminCtx := projectfixture.Context(ctx)
			inventory, err := projects.Inspect(adminCtx, reader, projectfixture.Participants)
			require.NoError(t, err)
			_, err = projects.Install(adminCtx, reader, inventory, []projectcatalog.Seed{{ID: "c2", Name: "c2"}, {ID: "0", Name: "empty-values"}}, io.Discard)
			require.NoError(t, err)
		}
		runtime, err := pgruntime.NewSQLDB(ctx, reader, config)
		require.NoError(t, err)
		defer runtime.Close(ctx)
		tenant, err := runtime.GetTenantConfiguration(ctx, "c2")
		require.NoError(t, err)
		require.Equal(t, "null", string(tenant.Values["nullable"]))
		require.Equal(t, "12345678901234567890.123456789", string(tenant.Values["precise"]))
		key := seedReopenedConfiguration(t, ctx, runtime)
		require.NoError(t, runtime.Close(ctx))
		reopened, err := pgruntime.NewSQLDB(ctx, reader, config)
		require.NoError(t, err)
		defer reopened.Close(ctx)
		assertReopenedConfiguration(t, ctx, reopened, key)
	})
}

func TestPostgresCellConfigurationUpgrade16(t *testing.T) {
	for _, layout := range archiveLayouts {
		t.Run(layout, func(t *testing.T) { exerciseCellConfigurationUpgrade(t, layout, false) })
	}
	for _, tamper := range []struct{ name, sql, diagnostic string }{
		{"disabled_guards", `ALTER TABLE pgjobdb.jobs DISABLE TRIGGER project_admission_row`, "guard bindings changed"},
		{"partial_target_schema", `CREATE TABLE pgjobdb.cell_configuration (tenant_id text)`, "unexpected cell configuration"},
	} {
		t.Run(tamper.name, func(t *testing.T) {
			withBareDatabaseDSN(t, func(ctx context.Context, db *sql.DB, dsn string) {
				format16Fixture(t, ctx, dsn, "direct_project")
				_, err := db.ExecContext(ctx, tamper.sql)
				require.NoError(t, err)
				before := catalogSnapshot(t, ctx, db)
				install := installer.Installer{DB: db}
				_, err = install.Preflight(ctx)
				require.ErrorContains(t, err, tamper.diagnostic)
				require.ErrorContains(t, install.Migrate(ctx), tamper.diagnostic)
				require.Equal(t, before, catalogSnapshot(t, ctx, db))
			})
		})
	}
}

func TestPostgresCellConfigurationUpgrade16Rollback(t *testing.T) {
	for _, layout := range archiveLayouts {
		t.Run(layout, func(t *testing.T) { exerciseCellConfigurationUpgrade(t, layout, true) })
	}
}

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
			require.ErrorContains(t, err, "existing database requires explicit verification or offline migration")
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
