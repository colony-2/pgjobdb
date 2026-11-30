package installer_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func TestCreateFormat14Fixture(t *testing.T) {
	ctx := projectfixture.Context(celltest.Context(context.Background()))
	db, err := sql.Open("postgres", os.Getenv("FIXTURE_DSN"))
	require.NoError(t, err)
	defer db.Close()
	install := installer.Installer{DB: db}
	layout := os.Getenv("FIXTURE_LAYOUT")
	switch layout {
	case "plain", "direct_project":
		require.NoError(t, install.Apply(ctx))
	case "migrated_project":
		_, err = db.ExecContext(ctx, format13)
		require.NoError(t, err)
		format13Job(t, ctx, db, "original")
		require.NoError(t, projects.PrepareShared(ctx, db))
		installFormat13ProjectFixture(t, ctx, db)
		require.NoError(t, install.Migrate(ctx))
	default:
		t.Fatalf("unknown layout %q", layout)
	}
	for _, id := range []string{"live-empty", "live-funded", "retained-empty", "retained-funded"} {
		format13Job(t, ctx, db, id)
	}
	for _, id := range []string{"retained-empty", "retained-funded"} {
		_, err = db.ExecContext(ctx, `SELECT pgjobdb.complete_native_unheld_job('c2',$1,'operator','success')`, id)
		require.NoError(t, err)
	}
	if installer.FormatVersion >= 15 {
		_, err = db.ExecContext(ctx, `UPDATE pgjobdb.cells SET archived_at_ns=123456789 WHERE tenant_id='c2'`)
		require.NoError(t, err)
	}
	_, err = db.ExecContext(ctx, `SELECT pgjobdb.set_crash_concern_threshold(7);
UPDATE pgjobdb.jobs SET consecutive_expirations=1, crash_budget_remaining=CASE job_id WHEN 'live-empty' THEN 0 ELSE 2 END;
UPDATE pgjobdb.jobs_archive SET consecutive_expirations=2, crash_budget_remaining=CASE job_id WHEN 'retained-empty' THEN 0 ELSE 3 END`)
	require.NoError(t, err)
	if layout == "direct_project" {
		require.NoError(t, projects.PrepareShared(ctx, db))
		inv, inspectErr := projects.Inspect(ctx, db, projectfixture.Participants)
		require.NoError(t, inspectErr)
		_, err = projects.Install(ctx, db, inv, []projectcatalog.Seed{{ID: "c2", Name: "c2"}}, io.Discard)
		require.NoError(t, err)
	}
	if installer.FormatVersion == 16 {
		seedFormat16TenantConfiguration(t, ctx, db, layout)
	}
	require.NoError(t, install.Verify(ctx))
}

type fixtureAdmission struct{}

func (fixtureAdmission) AdmitWrite(_ context.Context, tenant string) error {
	if tenant != "c2" && tenant != "0" {
		return jobdb.ErrProjectNotFound
	}
	return nil
}

func seedFormat16TenantConfiguration(t *testing.T, ctx context.Context, db *sql.DB, layout string) {
	t.Helper()
	var admin jobdb.ConfigurationAdmin
	emptyTenant := "0"
	if layout == "plain" {
		require.NoError(t, projects.PrepareShared(ctx, db))
		store, err := configuration.NewSQLStore(ctx, db, configuration.Postgres, fixtureAdmission{})
		require.NoError(t, err)
		admin = &configuration.Service{Store: store, Projects: fixtureAdmission{}}
	} else {
		runtime, err := pgruntime.NewSQLDB(ctx, db, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
		require.NoError(t, err)
		defer func() { require.NoError(t, runtime.Close(ctx)) }()
		created, err := runtime.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "fixture-empty-values", Name: "fixture-empty-values"})
		require.NoError(t, err)
		emptyTenant = created.Project.ID
		admin = runtime
	}
	for name, value := range map[string]json.RawMessage{"nullable": json.RawMessage(`null`), "precise": json.RawMessage(`12345678901234567890.123456789`)} {
		_, err := admin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: "c2", Name: name, Value: value})
		require.NoError(t, err)
	}
	_, err := admin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: emptyTenant, Name: "last", Value: json.RawMessage(`null`)})
	require.NoError(t, err)
	_, err = admin.RemoveTenantConfigurationValue(ctx, jobdb.RemoveTenantConfigurationValueRequest{TenantID: emptyTenant, Name: "last"})
	require.NoError(t, err)
}
