package integration_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/stretchr/testify/require"
)

func TestSelectedNativeEligibilityWithoutSource(t *testing.T) {
	runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
		ctx = runtimetest.PrimaryGoalContext(ctx)
		_, err := pgjobdb.CreateCell(ctx, db, jobdb.CreateCellRequest{TenantID: "c2", Name: "test", Repo: "example.test/test"})
		require.NoError(t, err)
		_, err = pgjobdb.CreateCell(ctx, db, jobdb.CreateCellRequest{TenantID: "c2", Name: "other", Repo: "example.test/other"})
		require.NoError(t, err)
		retired, err := pgjobdb.CreateCell(ctx, db, jobdb.CreateCellRequest{TenantID: "c2", Name: "retired", Repo: "example.test/retired"})
		require.NoError(t, err)
		_, err = pgjobdb.RetireCell(ctx, db, jobdb.RetireCellRequest{CellKey: jobdb.CellKey{TenantID: "c2", CellID: retired.ID}, IfMatch: `"` + retired.Revision + `"`})
		require.NoError(t, err)
		for _, fixture := range []struct{ id, cell, repo string }{{"open", "test", "example.test/test"}, {"foreign", "other", "example.test/other"}, {"drift", "test", "example.test/test"}, {"closed", "test", "example.test/test"}} {
			_, err = pgjobdb.SubmitJob(ctx, db, pgjobdb.SubmitJobRequest{TenantID: "c2", JobID: pgjobdb.JobID("origin-" + fixture.id), Cell: fixture.cell, CellRepo: fixture.repo, WorkerID: "test", JobType: "work"})
			require.NoError(t, err)
			retireNativeMember(t, ctx, db, "origin-"+fixture.id)
		}
		before := schedulerSnapshot(t, ctx, db)
		cases := []struct {
			id, goal, cell, repo string
		}{
			{"missing", "missing", "test", "example.test/test"},
			{"closed", "closed", "test", "example.test/test"},
			{"foreign", "foreign", "test", "example.test/test"},
			{"drift", "drift", "test", "example.test/old"},
			{"retired", "open", "retired", "example.test/retired"},
		}
		for _, c := range cases {
			p, err := pgjobdb.PrepareJob(ctx, db, pgjobdb.JobPreparation{Key: jobdb.JobKey{TenantId: "c2", JobId: c.id}, SelectedGoalID: c.goal, Cell: c.cell, CellRepo: c.repo, Descriptor: "submit " + c.id})
			require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported, c.id)
			require.Nil(t, p.Receipt)
			assertNoSelectedScheduler(t, ctx, db, c.id)
		}
		require.Equal(t, before, schedulerSnapshot(t, ctx, db))
	})
}
