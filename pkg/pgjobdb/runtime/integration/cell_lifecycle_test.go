package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	pg "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/integration/internal/jobdbtest"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/internal/projectgate"
	"github.com/stretchr/testify/require"
)

type lifecycleRow struct {
	ID, State, Revision string
	Created, Updated    int64
	Retired, Marker     sql.NullInt64
}

func cellRow(t *testing.T, db *sql.DB, tenant, id string) (row lifecycleRow) {
	t.Helper()
	require.NoError(t, db.QueryRow(`SELECT cell_id,state,revision,created_at_ns,updated_at_ns,retired_at_ns,archived_at_ns FROM pgjobdb.cells WHERE tenant_id=$1 AND ($2='' OR cell_id=$2)`, tenant, id).
		Scan(&row.ID, &row.State, &row.Revision, &row.Created, &row.Updated, &row.Retired, &row.Marker))
	return row
}

func openLifecycleDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func TestPostgresCellRestoreConformance(t *testing.T) {
	dsn := conformanceDSNFactory(t)(t)
	db := openLifecycleDB(t, dsn)
	var version string
	require.NoError(t, db.QueryRow(`SHOW server_version`).Scan(&version))
	t.Logf("PostgreSQL server_version=%s", version)
	gate := new(projectgate.Gate)
	t.Cleanup(func() { gate.Set(nil) })
	setup := projectgate.WithGate(context.Background(), gate)
	config := pg.Config{BlobStoreURI: "blobfs://" + t.TempDir()}
	var runtime *pg.Runtime
	var view jobdb.ConsumerRuntime
	var tenant, mapped string
	var before lifecycleRow
	var denialCalls, resets, reopens int
	open := func() jobdb.ConsumerRuntime {
		if runtime != nil {
			require.NoError(t, runtime.Close(setup))
			reopens++
		}
		var err error
		runtime, err = pg.OpenDSN(setup, dsn, config)
		require.NoError(t, err)
		view = jobdbtest.NewProjectBackend(runtime, "")
		if tenant != "" {
			mapped = view.(interface{ FixtureProjectID(string) string }).FixtureProjectID(tenant)
		}
		return view
	}
	t.Cleanup(func() {
		if runtime != nil {
			require.NoError(t, runtime.Close(setup))
		}
	})
	runtimetest.RunCellRestoreConformance(t, runtimetest.CellRestoreFixture{
		Runtime: open(), Reopen: open,
		WithAuthority: func(ctx context.Context, authority jobdb.CellAuthority) context.Context {
			if tenant == "" {
				tenant = authority.TenantID
			}
			return jobdb.WithCellAuthority(ctx, authority)
		},
		SetProjectAdmission: func(callback func(context.Context, string) error) {
			if callback == nil {
				gate.Set(nil)
				resets++
				if resets == 1 {
					t.Run("project_write_denied", func(t *testing.T) {
						require.Equal(t, 1, reopens)
						require.Equal(t, 1, denialCalls)
						require.Equal(t, before, cellRow(t, db, mapped, before.ID))
					})
				}
				return
			}
			if resets != 0 {
				gate.Set(callback)
				return
			}
			require.NotEqual(t, tenant, mapped)
			before = cellRow(t, db, mapped, "")
			require.Equal(t, string(jobdb.CellRetired), before.State)
			require.True(t, before.Retired.Valid)
			gate.Set(func(ctx context.Context, id string) error {
				denialCalls++
				require.Equal(t, mapped, id)
				err := callback(ctx, id)
				require.ErrorIs(t, err, jobdb.ErrProjectAccessDenied)
				return err
			})
		},
	})
	t.Run("project_write_reset", func(t *testing.T) {
		require.Equal(t, 1, reopens)
		require.Equal(t, 2, resets)
		row := cellRow(t, db, mapped, before.ID)
		require.Equal(t, string(jobdb.CellActive), row.State)
		require.NotEqual(t, before.Revision, row.Revision)
		require.Greater(t, row.Updated, before.Updated)
		require.Equal(t, before.Created, row.Created)
		require.Equal(t, before.Marker, row.Marker)
		require.False(t, row.Retired.Valid)
	})
}

var lifecycleGrants = map[string]bool{
	"cells.create": true, "cells.get": true, "cells.list": true, "cells.update": true,
	"cells.retire": true, "cells.restore": true, "jobs.submit": true, "jobs.acquire": true, "jobs.get": true,
}

func cellScope(ctx context.Context, tenant string, grants map[string]bool, cells map[string]bool) context.Context {
	return jobdb.WithCellAuthority(ctx, jobdb.CellAuthority{Principal: "lifecycle", TenantID: tenant, Permissions: grants, Cells: cells})
}

func lifecycleSetup(t *testing.T, rt *pg.Runtime) (context.Context, string) {
	t.Helper()
	ctx := projectfixture.Context(context.Background())
	project, err := rt.CreateProject(ctx, jobdb.CreateProjectRequest{Name: "lifecycle", RequestID: "lifecycle"})
	require.NoError(t, err)
	return cellScope(ctx, project.Project.ID, lifecycleGrants, nil), project.Project.ID
}

func newLifecycleCell(t *testing.T, ctx context.Context, rt *pg.Runtime, tenant, name string) jobdb.Cell {
	t.Helper()
	cell, err := rt.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: tenant, Name: name, Repo: "example.test/" + name})
	require.NoError(t, err)
	return cell
}

func lifecycleKey(cell jobdb.Cell) jobdb.CellKey {
	return jobdb.CellKey{TenantID: cell.TenantID, CellID: cell.ID}
}

func cellTag(cell jobdb.Cell) string { return fmt.Sprintf("%q", cell.Revision) }

func retireCell(t *testing.T, ctx context.Context, rt *pg.Runtime, cell jobdb.Cell) jobdb.Cell {
	t.Helper()
	retired, err := rt.RetireCell(ctx, jobdb.RetireCellRequest{CellKey: lifecycleKey(cell), IfMatch: cellTag(cell)})
	require.NoError(t, err)
	require.Equal(t, jobdb.CellRetired, retired.State)
	require.NotNil(t, retired.RetiredAt)
	require.NotEqual(t, cell.Revision, retired.Revision)
	return retired
}

func TestPostgresCellLifecycleGuards(t *testing.T) {
	dsn := conformanceDSNFactory(t)(t)
	db := openLifecycleDB(t, dsn)
	ctx := context.Background()
	rt, err := pg.NewSQLDB(ctx, db, pg.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rt.Close(ctx)) })
	ctx, tenant := lifecycleSetup(t, rt)
	cell := newLifecycleCell(t, ctx, rt, tenant, "guards")
	key := lifecycleKey(cell)
	activeRow := cellRow(t, db, tenant, cell.ID)
	_, err = pgjobdb.RetireCell(ctx, db, jobdb.RetireCellRequest{CellKey: key, IfMatch: `"bad tag"`})
	require.ErrorIs(t, err, jobdb.ErrInvalidCell)
	require.Equal(t, activeRow, cellRow(t, db, tenant, cell.ID))
	retired := retireCell(t, ctx, rt, cell)
	before := cellRow(t, db, tenant, cell.ID)
	req := jobdb.RestoreCellRequest{CellKey: key, IfMatch: cellTag(retired)}
	for _, check := range []struct {
		name string
		ctx  context.Context
		tag  string
		want error
	}{
		{"missing_read_grant", cellScope(ctx, tenant, map[string]bool{"cells.restore": true}, nil), req.IfMatch, jobdb.ErrCellForbidden},
		{"missing_action_grant", cellScope(ctx, tenant, map[string]bool{"cells.get": true, "cells.retire": true}, nil), req.IfMatch, jobdb.ErrCellForbidden},
		{"hidden_cell", cellScope(ctx, tenant, lifecycleGrants, map[string]bool{"not-this-cell": true}), req.IfMatch, jobdb.ErrCellNotFound},
		{"wrong_tenant", cellScope(ctx, "other", lifecycleGrants, nil), req.IfMatch, jobdb.ErrCellForbidden},
		{"missing_revision", ctx, "", jobdb.ErrCellPreconditionRequired},
		{"malformed_revision", ctx, `"bad tag"`, jobdb.ErrInvalidCell},
		{"stale_revision", ctx, cellTag(cell), jobdb.ErrCellPrecondition},
	} {
		t.Run(check.name, func(t *testing.T) {
			_, err := pgjobdb.RestoreCell(check.ctx, db, jobdb.RestoreCellRequest{CellKey: key, IfMatch: check.tag})
			require.ErrorIs(t, err, check.want)
			require.Equal(t, before, cellRow(t, db, tenant, cell.ID))
		})
	}
	t.Run("postgres_admission", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, `UPDATE public.jobdb_project_catalog SET admission=admission WHERE singleton=1`)
		require.NoError(t, err)
		_, err = pgjobdb.RestoreCell(ctx, tx, req)
		require.ErrorIs(t, err, jobdb.ErrProjectUnavailable, "uncommitted catalog proof must be rejected")
		require.NoError(t, tx.Rollback())
		require.Equal(t, before, cellRow(t, db, tenant, cell.ID))
	})
	t.Run("rollback", func(t *testing.T) {
		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		restored, err := pgjobdb.RestoreCell(ctx, tx, req)
		require.NoError(t, err)
		require.Equal(t, jobdb.CellActive, restored.State)
		require.NoError(t, tx.Rollback())
		require.Equal(t, before, cellRow(t, db, tenant, cell.ID))
	})
	t.Run("competing_sessions", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		other := openLifecycleDB(t, dsn)
		start := make(chan struct{})
		type result struct {
			cell jobdb.Cell
			err  error
		}
		results := make(chan result, 2)
		for _, pool := range []*sql.DB{db, other} {
			go func() {
				<-start
				restored, err := pgjobdb.RestoreCell(ctx, pool, req)
				results <- result{restored, err}
			}()
		}
		close(start)
		winner, loser := <-results, <-results
		if winner.err != nil {
			winner, loser = loser, winner
		}
		require.NoError(t, winner.err)
		require.ErrorIs(t, loser.err, jobdb.ErrCellPrecondition)
		row := cellRow(t, other, tenant, cell.ID)
		require.Equal(t, winner.cell.Revision, row.Revision)
		require.NotEqual(t, before.Revision, row.Revision)
		require.Equal(t, string(jobdb.CellActive), row.State)
	})
}

const historicalMarker int64 = 1720000000123456789

func markCell(t *testing.T, db *sql.DB, cell jobdb.Cell) {
	t.Helper()
	result, err := db.Exec(`UPDATE pgjobdb.cells SET archived_at_ns=$3 WHERE tenant_id=$1 AND cell_id=$2`, cell.TenantID, cell.ID, historicalMarker)
	require.NoError(t, err)
	count, err := result.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

func submitCellWork(ctx context.Context, rt *pg.Runtime, cell jobdb.Cell, id string) (jobdb.JobHandle, error) {
	return rt.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: cell.TenantID, Cell: cell.Name, JobID: id, JobType: "work", Data: jobdb.NewTaskDataOrPanic(1)}})
}

func acquireCellWork(ctx context.Context, rt *pg.Runtime, key jobdb.JobKey) (jobdb.ExecutionLease, error) {
	return rt.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute})
}

func completeCellWork(t *testing.T, ctx context.Context, lease jobdb.ExecutionLease) {
	t.Helper()
	require.NoError(t, lease.Complete(ctx, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &jobdb.Chapter{
		Ordinal: 1, TaskType: "work", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{
			Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"done"`)}},
		},
	}}))
}

func TestPostgresCellHistoricalArchiveMarker(t *testing.T) {
	dsn := conformanceDSNFactory(t)(t)
	db := openLifecycleDB(t, dsn)
	config := pg.Config{BlobStoreURI: "blobfs://" + t.TempDir()}
	open := func() *pg.Runtime {
		rt, err := pg.OpenDSN(context.Background(), dsn, config)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, rt.Close(context.Background())) })
		return rt
	}
	rt := open()
	ctx, tenant := lifecycleSetup(t, rt)
	cell := newLifecycleCell(t, ctx, rt, tenant, "marked")
	control := newLifecycleCell(t, ctx, rt, tenant, "control")
	key := lifecycleKey(cell)
	markCell(t, db, cell)
	assertRow := func(expected jobdb.Cell) {
		t.Helper()
		row := cellRow(t, db, tenant, cell.ID)
		require.Equal(t, sql.NullInt64{Int64: historicalMarker, Valid: true}, row.Marker)
		require.Equal(t, string(expected.State), row.State)
		require.Equal(t, expected.Revision, row.Revision)
		require.Equal(t, expected.RetiredAt != nil, row.Retired.Valid)
		if expected.RetiredAt != nil {
			require.Equal(t, expected.RetiredAt.UnixNano(), row.Retired.Int64)
		}
		got, err := rt.GetCell(ctx, key)
		require.NoError(t, err)
		require.Equal(t, expected, got)
	}
	assertRow(cell)
	list, err := rt.ListCells(ctx, jobdb.ListCellsRequest{TenantID: tenant, State: "ACTIVE"})
	require.NoError(t, err)
	require.ElementsMatch(t, []jobdb.Cell{cell, control}, list.Cells)
	name := "new-name"
	cell, err = rt.UpdateCell(ctx, jobdb.UpdateCellRequest{CellKey: key, IfMatch: cellTag(cell), Name: &name})
	require.NoError(t, err)
	assertRow(cell)
	require.Equal(t, []string{"marked"}, cell.Aliases)
	old, err := submitCellWork(ctx, rt, cell, "marked-history")
	require.NoError(t, err)
	lease, err := acquireCellWork(ctx, rt, old.JobKey)
	require.NoError(t, err)
	require.NotNil(t, lease)
	completeCellWork(t, ctx, lease)
	retired := retireCell(t, ctx, rt, cell)
	assertRow(retired)
	require.NoError(t, rt.Close(ctx))
	rt = open()
	assertRow(retired)
	_, err = submitCellWork(ctx, rt, cell, "blocked")
	require.ErrorIs(t, err, jobdb.ErrCellRetired)
	restored, err := rt.RestoreCell(ctx, jobdb.RestoreCellRequest{CellKey: key, IfMatch: cellTag(retired)})
	require.NoError(t, err)
	require.Equal(t, jobdb.CellActive, restored.State)
	assertRow(restored)
	fresh, err := submitCellWork(ctx, rt, restored, "fresh")
	require.NoError(t, err)
	lease, err = acquireCellWork(ctx, rt, fresh.JobKey)
	require.NoError(t, err)
	require.NotNil(t, lease)
	lease, err = acquireCellWork(ctx, rt, old.JobKey)
	require.NoError(t, err)
	require.Nil(t, lease)
	control = retireCell(t, ctx, rt, control)
	_, err = rt.RestoreCell(ctx, jobdb.RestoreCellRequest{CellKey: lifecycleKey(control), IfMatch: cellTag(control)})
	require.NoError(t, err)
	require.False(t, cellRow(t, db, tenant, control.ID).Marker.Valid)
}
