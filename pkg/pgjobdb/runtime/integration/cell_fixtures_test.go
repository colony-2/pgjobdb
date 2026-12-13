package integration_test

import (
	"context"
	"errors"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/stretchr/testify/require"
)

// submitCellJob explicitly registers the target used by non-cell test fixtures.
func submitCellJob(ctx context.Context, db pgjobdb.DB, req pgjobdb.SubmitJobRequest) (*pgjobdb.SubmitJobResult, error) {
	if req.Cell != "" && req.CellRepo != "" {
		_, err := pgjobdb.CreateCell(ctx, db, jobdb.CreateCellRequest{TenantID: string(req.TenantID), Name: req.Cell, Repo: req.CellRepo})
		if err != nil && !errors.Is(err, jobdb.ErrCellConflict) {
			return nil, err
		}
	}
	return pgjobdb.SubmitJob(ctx, db, req)
}

func nativeExactJob(t *testing.T, ctx context.Context, db pgjobdb.DB, id string) *pgjobdb.JobDetail {
	t.Helper()
	_, err := submitCellJob(ctx, db, pgjobdb.SubmitJobRequest{Cell: "test", CellRepo: "example.test/test", TenantID: "c2", JobID: pgjobdb.JobID(id), WorkerID: "submit", JobType: "work"})
	require.NoError(t, err)
	job, err := pgjobdb.GetJob(ctx, db, "c2", pgjobdb.JobID(id))
	require.NoError(t, err)
	require.Empty(t, job.GoalID)
	return job
}

func nativeExactWait(id string, jobID pgjobdb.JobID) *jobdb.DependencyWait {
	return &jobdb.DependencyWait{WaitID: id, Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: string(jobID)}, Condition: jobdb.JobPrereqSuccess}}}
}
