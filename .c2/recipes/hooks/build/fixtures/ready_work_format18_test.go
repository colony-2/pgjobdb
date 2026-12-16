package integration_test

import (
	"os"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/projectstorage"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func TestSeedReadyWorkFormat18(test *testing.T) {
	ctx := celltest.Context(test.Context())
	layout, role := os.Getenv("FIXTURE_LAYOUT"), os.Getenv("FIXTURE_SERVING_ROLE")
	admin := format18DB(test, os.Getenv("FIXTURE_OPERATOR_DSN"))
	switch layout {
	case "plain":
		require.NoError(test, projectfixture.Prepare(ctx, admin))
	case "supersession":
		require.NoError(test, projectfixture.PrepareWithSupersession(ctx, admin, projects.SupersessionOptions{RuntimeRole: role}))
	default:
		test.Fatalf("unknown fixture layout %q", layout)
	}
	tx, err := admin.BeginTx(ctx, nil)
	require.NoError(test, err)
	defer tx.Rollback()
	require.NoError(test, projectstorage.ProvisionFreshServingLogin(ctx, tx, role))
	require.NoError(test, tx.Commit())
	runtime, err := pgruntime.OpenDSN(ctx, os.Getenv("FIXTURE_SERVING_DSN"), pgruntime.Config{
		BlobStoreURI: "blobfs://" + os.Getenv("FIXTURE_ARTIFACTS"), MaxInlineArtifactBytes: 1,
	})
	require.NoError(test, err)
	defer func() { require.NoError(test, runtime.Close(ctx)) }()
	require.Equal(test, layout == "supersession", runtime.SupportsJobSupersession())
	for _, cell := range []string{"format18", "retained"} {
		_, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: cell, Repo: "example.test/" + cell})
		require.NoError(test, err)
	}
	completeFormat18Job(test, ctx, runtime, "c2", "retained-finished", []byte{0, 1, 127, 255, 9, 32})
	submit := func(id string, deps ...jobdb.Dependency) jobdb.JobKey {
		handle, err := runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
			TenantId: "c2", JobID: id, Cell: "retained", CellRepo: "example.test/retained",
			JobType: "retained", Data: jobdb.NewTaskDataOrPanic("from baseline"), Dependencies: deps,
		}})
		require.NoError(test, err)
		return handle.JobKey
	}
	parent := submit("retained-parent")
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: parent,
		WorkerID: "fixture", Routes: []jobdb.Route{{JobType: "retained"}}, LeaseDuration: time.Minute})
	require.NoError(test, err)
	require.NotNil(test, lease)
	_, err = lease.(jobdb.RenewableExecutionLease).Renew(ctx)
	require.NoError(test, err)
	submit("retained-waiter", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: parent.JobId}, Condition: jobdb.JobPrereqSuccess})
}
