package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/stretchr/testify/require"
)

func orderedJobWriters(t *testing.T, ctx context.Context, db *sql.DB, first, second func(pgjobdb.DB) error) error {
	t.Helper()
	transaction, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer transaction.Rollback()
	_, err = transaction.ExecContext(ctx, `SELECT pgjobdb._goal_lock('c2')`)
	require.NoError(t, err)
	require.NoError(t, first(transaction))
	peer, err := db.Conn(ctx)
	require.NoError(t, err)
	defer peer.Close()
	var pid int
	require.NoError(t, peer.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&pid))
	result := make(chan error, 1)
	go func() { result <- second(peer) }()
	require.Eventually(t, func() bool {
		var waiting bool
		err := db.QueryRowContext(ctx, `SELECT wait_event='advisory' FROM pg_stat_activity WHERE pid=$1`, pid).Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, transaction.Commit())
	return <-result
}

func reopenExactScheduler(t *testing.T, ctx context.Context, db *sql.DB) *sql.DB {
	t.Helper()
	var port string
	require.NoError(t, db.QueryRowContext(ctx, `SHOW port`).Scan(&port))
	peer, err := sql.Open("postgres", fmt.Sprintf("host=localhost port=%s user=postgres password=postgres dbname=postgres sslmode=disable", port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, peer.Close()) })
	return peer
}

func TestExactJobIndependentCommitOrders(t *testing.T) {
	runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
		for _, reverse := range []bool{false, true} {
			t.Run(fmt.Sprintf("terminal_race_reverse_%v", reverse), func(t *testing.T) {
				id := fmt.Sprintf("terminal-%v", reverse)
				nativeExactJob(t, ctx, db, id)
				lease := nativeGoalLease(t, ctx, db, id)
				fail := func(peer pgjobdb.DB) error {
					return lease.Complete(ctx, peer, pgjobdb.Completion{Status: pgjobdb.CompletionFailedApp})
				}
				succeed := func(peer pgjobdb.DB) error {
					return lease.Complete(ctx, peer, pgjobdb.Completion{Status: pgjobdb.CompletionSuccess})
				}
				first, second, expected := fail, succeed, pgjobdb.CompletionFailedApp
				if reverse {
					first, second, expected = succeed, fail, pgjobdb.CompletionSuccess
				}
				require.Error(t, orderedJobWriters(t, ctx, db, first, second))
				job, err := pgjobdb.GetJob(ctx, reopenExactScheduler(t, ctx, db), "c2", pgjobdb.JobID(id))
				require.NoError(t, err)
				require.Equal(t, &expected, job.CompletionStatus)
			})
			t.Run(fmt.Sprintf("failure_and_publication_reverse_%v", reverse), func(t *testing.T) {
				source := nativeExactJob(t, ctx, db, fmt.Sprintf("publish-source-%v", reverse))
				lease := nativeGoalLease(t, ctx, db, string(source.JobID))
				id := fmt.Sprintf("publish-exact-%v", reverse)
				request := ordinaryExactRequest(id)
				request.Dependencies = nativeExactWait("submission", source.JobID).Dependencies
				publish := func(peer pgjobdb.DB) error { _, err := pgjobdb.SubmitJob(ctx, peer, request); return err }
				fail := func(peer pgjobdb.DB) error {
					return lease.Complete(ctx, peer, pgjobdb.Completion{Status: pgjobdb.CompletionFailedApp})
				}
				if reverse {
					publish, fail = fail, publish
				}
				require.NoError(t, orderedJobWriters(t, ctx, db, publish, fail))
				wait, err := pgjobdb.GetDependencyWait(ctx, reopenExactScheduler(t, ctx, db), exactSubmissionWaitKey(id))
				require.NoError(t, err)
				require.Equal(t, jobdb.DependencyFailed, wait.State)
				require.Equal(t, string(source.JobID), wait.Failure.JobID)
			})
		}
	})
}

func ordinaryExactRequest(id string) pgjobdb.SubmitJobRequest {
	return pgjobdb.SubmitJobRequest{Cell: "test", CellRepo: "example.test/test", TenantID: "c2", JobID: pgjobdb.JobID(id), WorkerID: "submitter", JobType: "work"}
}

func exactSubmissionWaitKey(id string) jobdb.DependencyWaitKey {
	return jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: "c2", JobId: id}, WaitID: "submission"}
}

func TestExactJobSimultaneousAdmission(t *testing.T) {
	runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
		nativeExactJob(t, ctx, db, "seed")
		for _, equivalent := range []bool{false, true} {
			t.Run(fmt.Sprintf("equivalent_%v", equivalent), func(t *testing.T) {
				id := fmt.Sprintf("submit-race-%v", equivalent)
				first, second := ordinaryExactRequest(id), ordinaryExactRequest(id)
				if !equivalent {
					second.JobType = "other"
				}
				var one, two *pgjobdb.SubmitJobResult
				errs := raceGoalWrites(t, ctx, db, func(peer pgjobdb.DB) error {
					var err error
					one, err = pgjobdb.SubmitJob(ctx, peer, first)
					return err
				}, func(peer pgjobdb.DB) error {
					var err error
					two, err = pgjobdb.SubmitJob(ctx, peer, second)
					return err
				})
				conflicts := 0
				for _, err := range errs {
					if err != nil {
						require.ErrorContains(t, err, "different immutable facts")
						conflicts++
					}
				}
				if equivalent {
					require.Zero(t, conflicts)
					require.Equal(t, one.JobID, two.JobID)
					require.NotEqual(t, one.Created, two.Created)
				} else {
					require.Equal(t, 1, conflicts)
				}
				var rows int
				require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM pgjobdb.job_facts WHERE tenant_id='c2' AND job_id=$1`, id).Scan(&rows))
				require.Equal(t, 1, rows)
			})
		}
	})
}

func TestExactJobSettlementRollbackAndReopen(t *testing.T) {
	runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
		source := nativeExactJob(t, ctx, db, "fault-origin")
		request := ordinaryExactRequest("fault-waiter")
		request.Dependencies = nativeExactWait("submission", source.JobID).Dependencies
		_, err := pgjobdb.SubmitJob(ctx, db, request)
		require.NoError(t, err)
		lease := nativeGoalLease(t, ctx, db, string(source.JobID))
		_, err = db.ExecContext(ctx, `CREATE FUNCTION pgjobdb.test_terminal_failure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF NEW.completion_status='failed_app' THEN RAISE EXCEPTION 'injected_terminal_failure'; END IF; RETURN NEW; END $$;
CREATE TRIGGER test_terminal_failure BEFORE INSERT ON pgjobdb.jobs_archive FOR EACH ROW EXECUTE FUNCTION pgjobdb.test_terminal_failure()`)
		require.NoError(t, err)
		before := schedulerSnapshot(t, ctx, db)
		completion := pgjobdb.Completion{Status: pgjobdb.CompletionFailedApp, Detail: " exact\n保存 "}
		require.ErrorContains(t, lease.Complete(ctx, db, completion), "injected_terminal_failure")
		require.Equal(t, before, schedulerSnapshot(t, ctx, db))
		_, err = db.ExecContext(ctx, `DROP TRIGGER test_terminal_failure ON pgjobdb.jobs_archive; DROP FUNCTION pgjobdb.test_terminal_failure()`)
		require.NoError(t, err)
		require.NoError(t, lease.Complete(ctx, db, completion))
		key := exactSubmissionWaitKey("fault-waiter")
		committed, err := pgjobdb.GetDependencyWait(ctx, db, key)
		require.NoError(t, err)
		require.Equal(t, jobdb.DependencyFailed, committed.State)
		require.Equal(t, string(source.JobID), committed.Failure.JobID)
		peer := reopenExactScheduler(t, ctx, db)
		before = schedulerSnapshot(t, ctx, peer)
		replay, err := pgjobdb.SubmitJob(ctx, peer, request)
		require.NoError(t, err)
		require.False(t, replay.Created)
		require.Equal(t, before, schedulerSnapshot(t, ctx, peer))
		replayedWait, err := pgjobdb.GetDependencyWait(ctx, peer, key)
		require.NoError(t, err)
		require.Equal(t, committed, replayedWait)
	})
}
