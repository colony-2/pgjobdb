package installer_test

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func TestSeedFrozenSupersessionFixture(t *testing.T) {
	dsn := os.Getenv("FIXTURE_DSN")
	require.NotEmpty(t, dsn)
	store := os.Getenv("FIXTURE_ARTIFACT_STORE")
	require.NotEmpty(t, store)
	database, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer database.Close()
	ctx := celltest.Context(context.Background())
	require.NoError(t, projectfixture.Prepare(ctx, database))
	runtime, err := pgruntime.OpenDSN(ctx, dsn, pgruntime.Config{BlobStoreURI: "blobfs://" + store, MaxInlineArtifactBytes: 1})
	require.NoError(t, err)
	defer runtime.Close(ctx)
	submit := func(id string, deps ...jobdb.Dependency) jobdb.JobKey {
		handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
			TenantId: "c2", JobID: id, Cell: "test", CellRepo: "example.test/test", JobType: "work", Dependencies: deps,
			Data: jobdb.NewTaskDataOrPanic(id, jobdb.NewArtifactFromBytes("seed.bin", []byte{0, 1, 127, 255})),
		}})
		require.NoError(t, err)
		return handle.JobKey
	}
	source := submit("historical-source")
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: source, WorkerID: "fixture"}))
	if installer.FormatVersion == 18 {
		_, err = runtime.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{JobID: "historical-restart", PriorJobKey: source, Cell: "test"}})
		require.NoError(t, err)
	}
	previous := submit("historical-predecessor")
	submit("historical-wait", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: previous.JobId}, Condition: jobdb.JobPrereqSuccess})
}
