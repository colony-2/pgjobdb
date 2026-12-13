package installer_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/stretchr/testify/require"
)

func TestRetirementInventoryCandidateFreeWait(t *testing.T) {
	withBareDatabase(t, func(ctx context.Context, db *sql.DB) {
		_, inventory := prepareCandidateFreeWait(t, ctx, db)
		install := installer.Installer{DB: db}
		repeat, err := install.CheckGoalRetirement(ctx)
		require.NoError(t, err)
		require.Equal(t, inventory, repeat)
	})
}

func prepareCandidateFreeWait(t *testing.T, ctx context.Context, db *sql.DB) (string, installer.RetirementInventory) {
	t.Helper()
	_, err := db.ExecContext(ctx, format9)
	require.NoError(t, err)
	goal := historicalJob(t, ctx, db, 9, "producer")
	historicalJob(t, ctx, db, 9, "consumer")
	install := installer.Installer{DB: db}
	clear, err := install.CheckGoalRetirement(ctx)
	require.NoError(t, err)
	require.True(t, clear.Clear(), "%+v", clear)
	_, err = db.ExecContext(ctx, `SELECT pgjobdb._register_wait('c2','consumer',jsonb_build_object('waitId','legacy',
	 'dependencies',jsonb_build_array(jsonb_build_object('target',jsonb_build_object('goalId',$1::text),'condition','success'))))`, goal)
	require.NoError(t, err)
	oldReport, err := install.Preflight(ctx)
	require.NoError(t, err)
	require.Empty(t, oldReport.AffectedWaits)
	inventory, err := install.CheckGoalRetirement(ctx)
	require.NoError(t, err)
	require.Equal(t, 9, inventory.SourceFormat)
	require.True(t, inventory.Complete)
	require.False(t, inventory.Clear())
	require.Len(t, inventory.Blockers, 1)
	require.JSONEq(t, `{"category":"legacy_wait","tenantId":"c2","jobId":"consumer","waitId":"legacy"}`, string(inventory.Blockers[0]))
	return goal, inventory
}

func TestRetirementInventoryExactWaitDependencies(t *testing.T) {
	withBareDatabase(t, func(ctx context.Context, db *sql.DB) {
		_, err := db.ExecContext(ctx, format9)
		require.NoError(t, err)
		historicalJob(t, ctx, db, 9, "producer")
		historicalJob(t, ctx, db, 9, "completed")
		historicalJob(t, ctx, db, 9, "consumer")
		historicalComplete(t, ctx, db, "completed", "success")
		_, err = db.ExecContext(ctx, `SELECT pgjobdb._register_wait('c2','consumer',
		 '{"waitId":"valid","dependencies":[{"target":{"jobId":"completed"},"condition":"success"},{"target":{"jobId":"producer"},"condition":"success"}]}');
		 SELECT pgjobdb._register_wait('c2','consumer',
		 '{"waitId":"missing-edge","dependencies":[{"target":{"jobId":"producer"},"condition":"success"}]}');
		 SELECT pgjobdb._register_wait('c2','consumer',
		 '{"waitId":"changed-condition","dependencies":[{"target":{"jobId":"producer"},"condition":"success"}]}')`)
		require.NoError(t, err)
		install := installer.Installer{DB: db}
		clear, err := install.CheckGoalRetirement(ctx)
		require.NoError(t, err)
		require.True(t, clear.Clear(), "%+v", clear)
		_, err = db.ExecContext(ctx, `UPDATE pgjobdb.dependency_waits SET outcome=jsonb_set(outcome,'{dependencies}','[]') WHERE wait_id='missing-edge';
		 DELETE FROM pgjobdb.dependency_targets WHERE wait_id='missing-edge';
		 UPDATE pgjobdb.dependency_waits SET outcome=jsonb_set(outcome,'{dependencies,0,condition}','"complete"') WHERE wait_id='changed-condition'`)
		require.NoError(t, err)
		const durableWaits = `SELECT jsonb_build_array(
		 (SELECT jsonb_agg(to_jsonb(w) ORDER BY wait_id) FROM pgjobdb.dependency_waits w),
		 (SELECT jsonb_agg(to_jsonb(d) ORDER BY wait_id) FROM pgjobdb.dependency_targets d))::text`
		var before, after string
		require.NoError(t, db.QueryRowContext(ctx, durableWaits).Scan(&before))
		inventory, err := install.CheckGoalRetirement(ctx)
		require.NoError(t, err)
		require.True(t, inventory.Complete)
		require.False(t, inventory.Clear())
		require.Len(t, inventory.Blockers, 3)
		require.JSONEq(t, `{"category":"invalid_wait_dependencies","tenantId":"c2","jobId":"consumer","waitId":"changed-condition"}`, string(inventory.Blockers[0]))
		require.JSONEq(t, `{"category":"invalid_wait_dependencies","tenantId":"c2","jobId":"consumer","waitId":"missing-edge"}`, string(inventory.Blockers[1]))
		require.JSONEq(t, `{"category":"invalid_pending_wait","tenantId":"c2","jobId":"consumer","waitId":"missing-edge"}`, string(inventory.Blockers[2]))
		require.NoError(t, db.QueryRowContext(ctx, durableWaits).Scan(&after))
		require.Equal(t, before, after)
	})
}

func TestExactWaitRedactsBeforePagination(t *testing.T) {
	runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
		cell, err := pgjobdb.CreateCell(ctx, db, jobdb.CreateCellRequest{TenantID: "c2", Name: "test", Repo: "example.test/test"})
		require.NoError(t, err)
		for _, id := range []string{"producer", "private", "a-denied", "b-visible", "c-denied", "d-visible"} {
			_, err := pgjobdb.SubmitJob(ctx, db, pgjobdb.SubmitJobRequest{TenantID: "c2", Cell: cell.Name, CellRepo: cell.Repo, JobID: pgjobdb.JobID(id), JobType: "work", WorkerID: "test"})
			require.NoError(t, err)
		}
		_, err = db.ExecContext(ctx, `SELECT pgjobdb._register_wait('c2',job_id,jsonb_build_object('waitId','pending','dependencies',
		 CASE WHEN job_id='b-visible' THEN jsonb_build_array('{"target":{"jobId":"private"},"condition":"success"}'::jsonb) ELSE '[]'::jsonb END
		 || '[{"target":{"jobId":"producer"},"condition":"success"}]'::jsonb))
		 FROM pgjobdb.jobs WHERE job_id LIKE '%-visible' OR job_id LIKE '%-denied';
		 CREATE ROLE scoped_wait_reader NOSUPERUSER NOINHERIT NOBYPASSRLS;
		 GRANT USAGE ON SCHEMA pgjobdb TO scoped_wait_reader;
		 GRANT SELECT ON ALL TABLES IN SCHEMA pgjobdb TO scoped_wait_reader`)
		require.NoError(t, err)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, `SET ROLE scoped_wait_reader`)
		require.NoError(t, err)
		var superuser bool
		require.NoError(t, conn.QueryRowContext(ctx, `SELECT rolsuper FROM pg_roles WHERE rolname=current_user`).Scan(&superuser))
		require.False(t, superuser)
		policy := jobdb.WithJobReadAuthorizer(ctx, func(_ context.Context, key jobdb.JobKey) error {
			if key.TenantId != "c2" || key.JobId == "a-denied" || key.JobId == "c-denied" || key.JobId == "private" {
				return jobdb.ErrCellForbidden
			}
			return nil
		})
		query := jobdb.ListDependencyWaitsRequest{TenantId: "c2", Target: &jobdb.DependencyTarget{JobID: "producer"}, PageSize: 1}
		page, err := pgjobdb.ListDependencyWaits(policy, conn, query)
		require.NoError(t, err)
		require.Len(t, page.Waits, 1)
		require.Equal(t, "b-visible", page.Waits[0].JobKey.JobId)
		require.Len(t, page.Waits[0].Dependencies, 1)
		require.Equal(t, "producer", page.Waits[0].Dependencies[0].Target.JobID)
		require.NotEmpty(t, page.NextPageToken)
		query.PageToken = page.NextPageToken
		page, err = pgjobdb.ListDependencyWaits(policy, conn, query)
		require.NoError(t, err)
		require.Len(t, page.Waits, 1)
		require.Equal(t, "d-visible", page.Waits[0].JobKey.JobId)
		require.Empty(t, page.NextPageToken)
		query.Target = &jobdb.DependencyTarget{JobID: "private"}
		_, err = pgjobdb.ListDependencyWaits(policy, conn, query)
		require.ErrorIs(t, err, jobdb.ErrCellForbidden)
		_, err = pgjobdb.GetDependencyWait(policy, conn, jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: "c2", JobId: "a-denied"}, WaitID: "pending"})
		require.ErrorIs(t, err, jobdb.ErrCellForbidden)
	})
}

func TestRetirementInventoryRetainedSchedule(t *testing.T) {
	withBareDatabase(t, func(ctx context.Context, db *sql.DB) {
		_, err := db.ExecContext(ctx, format9)
		require.NoError(t, err)
		historicalJob(t, ctx, db, 9, "producer")
		install := installer.Installer{DB: db}
		prepareFrozenFormat17(t, ctx, db)
		clear, err := install.CheckGoalRetirement(ctx)
		require.NoError(t, err)
		require.Equal(t, 17, clear.SourceFormat)
		require.Contains(t, clear.Checks, "schedules")
		require.True(t, clear.Clear())
		_, err = db.ExecContext(ctx, `INSERT INTO pgjobdb.schedules
		 (tenant_id,schedule_id,state,generation,spec_hash,trigger,target_job_type,target_snapshot,overlap_policy,failure_policy,cell_id,cell_name,cell_repo)
		 VALUES ('c2','schedule','PAUSED',1,'hash','{}','collect','{}','skip','{}','historical-cell','test','example.test/test')`)
		require.NoError(t, err)
		inventory, err := install.CheckGoalRetirement(ctx)
		require.NoError(t, err)
		require.True(t, inventory.Complete)
		require.False(t, inventory.Clear())
		require.Len(t, inventory.Blockers, 1)
		var blocker map[string]any
		require.NoError(t, json.Unmarshal(inventory.Blockers[0], &blocker))
		require.Equal(t, "legacy_schedule", blocker["category"])
		require.Equal(t, "schedule", blocker["scheduleId"])
	})
}

func prepareFrozenFormat17(t *testing.T, ctx context.Context, database *sql.DB) {
	t.Helper()
	var port string
	require.NoError(t, database.QueryRowContext(ctx, `SHOW port`).Scan(&port))
	runFrozenFormat17(t, ctx, fmt.Sprintf("host=localhost port=%s user=postgres password=postgres dbname=postgres sslmode=disable", port), "migrate")
}

func runFrozenFormat17(t *testing.T, ctx context.Context, dsn, action string) {
	t.Helper()
	fixture := os.Getenv("PGJOBDB_TEST_FORMAT17_FIXTURE")
	require.NotEmpty(t, fixture, "build the pinned format-17 fixture runner before running this test")
	command := exec.CommandContext(ctx, fixture, "-test.v", "-test.run=^TestPrepareFrozenFormat17Fixture$")
	command.Env = append(os.Environ(), "FIXTURE_DSN="+dsn, "FIXTURE_ACTION="+action)
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)
}
