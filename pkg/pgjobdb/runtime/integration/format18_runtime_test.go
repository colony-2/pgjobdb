package integration_test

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

func TestFormat18ExactJobLifecycle(t *testing.T) {
	exercise := func(ctx context.Context, database *sql.DB) {
		install := installer.Installer{DB: database}
		require.NoError(t, install.Verify(ctx))
		runtime, err := pgruntime.NewSQLDB(ctx, database, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
		require.NoError(t, err)
		defer runtime.Close(ctx)
		producer := goalSubmit(t, runtime, "format18-producer")
		consumer := goalSubmit(t, runtime, "format18-consumer", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: producer.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess})
		require.NoError(t, install.Verify(ctx), "verify with ordinary jobs that have no historical goal identity")
		require.Nil(t, goalLease(t, runtime, consumer))
		goalComplete(t, runtime, producer, true)
		wait, err := runtime.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "submission"})
		require.NoError(t, err)
		require.Equal(t, jobdb.DependencySatisfied, wait.State)
		require.Equal(t, producer.JobKey.JobId, wait.Dependencies[0].SatisfiedByJobID)
		require.NotNil(t, goalLease(t, runtime, consumer))
		old, err := runtime.GetJob(ctx, producer.JobKey)
		require.NoError(t, err)
		require.Nil(t, old.RestartSource)
		request := jobdb.SubmitRestartJobRequest{RequestID: "format18-restart", Job: jobdb.SubmitRestartJob{Cell: "test", PriorJobKey: producer.JobKey}}
		destination, err := runtime.SubmitRestartJob(ctx, request)
		require.NoError(t, err)
		retry, err := runtime.SubmitRestartJob(ctx, request)
		require.NoError(t, err)
		require.Equal(t, destination, retry)
		readable := jobdb.WithJobReadAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
		newJob, err := runtime.GetJob(readable, destination.JobKey)
		require.NoError(t, err)
		require.Equal(t, &producer.JobKey, newJob.RestartSource)
		limited := jobdb.WithJobReadAuthorizer(ctx, func(_ context.Context, key jobdb.JobKey) error {
			if key != destination.JobKey {
				return jobdb.ErrJobNotFound
			}
			return nil
		})
		newJob, err = runtime.GetJob(limited, destination.JobKey)
		require.NoError(t, err)
		require.Nil(t, newJob.RestartSource)
		request.Job.ShareGoal = true
		_, err = runtime.SubmitRestartJob(ctx, request)
		require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	}
	if dsn := os.Getenv("PGJOBDB_DISPOSABLE_FORMAT18_DSN"); dsn != "" {
		database, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		defer database.Close()
		ctx := celltest.Context(context.Background())
		var superuser bool
		require.NoError(t, database.QueryRowContext(ctx, `SELECT rolsuper FROM pg_roles WHERE rolname=current_user`).Scan(&superuser))
		require.False(t, superuser)
		require.NoError(t, projectfixture.Prepare(ctx, database))
		exercise(ctx, database)
		return
	}
	withPreparedDatabase(t, exercise)
}
