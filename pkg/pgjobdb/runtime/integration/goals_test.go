package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func goalRuntimes(t *testing.T, run func(*testing.T, jobdb.ConsumerRuntime)) {
	for _, transport := range []string{"embedded", "http", "http-signed"} {
		t.Run(transport, func(t *testing.T) { run(t, configurationTransport(t, conformanceRuntimeFactory(t)(t), transport)) })
	}
}
func goalSubmit(t *testing.T, r jobdb.ConsumerRuntime, id string, deps ...jobdb.Dependency) jobdb.JobHandle {
	t.Helper()
	handle, err := celltest.Submit(r, celltest.Context(context.Background()), jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "c2", JobID: id, JobType: "work", Data: jobdb.NewTaskDataOrPanic("input"), Dependencies: deps}})
	require.NoError(t, err)
	return handle
}
func goalLease(t *testing.T, r jobdb.ConsumerRuntime, h jobdb.JobHandle) jobdb.ExecutionLease {
	t.Helper()
	lease, err := r.GetJobLease(celltest.Context(context.Background()), jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	return lease
}
func goalComplete(t *testing.T, r jobdb.ConsumerRuntime, h jobdb.JobHandle, success bool) {
	t.Helper()
	lease := goalLease(t, r, h)
	require.NotNil(t, lease)
	require.Equal(t, h.JobKey, lease.Job().JobKey)
	var outcome jobdb.ChapterOutcome = jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"done"`)}}
	status := "success"
	if !success {
		status = "failed_app"
		outcome = jobdb.AppErrorOutcome{Error: jobdb.AppErrorPayload{Message: "try again"}}
	}
	chapter := jobdb.Chapter{Ordinal: 1, TaskType: "work", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: outcome}}
	require.NoError(t, lease.Complete(celltest.Context(context.Background()), jobdb.CompleteExecutionRequest{Status: status, Chapter: &chapter}))
}
func TestDependencyTimeoutCancellationAndValidation(t *testing.T) {
	goalRuntimes(t, func(t *testing.T, r jobdb.ConsumerRuntime) {
		ctx := celltest.Context(context.Background())
		a := goalSubmit(t, r, "a")
		consumer := goalSubmit(t, r, "consumer")
		lease := goalLease(t, r, consumer)
		past := time.Now().Add(-time.Second).UTC()
		wait := jobdb.DependencyWait{WaitID: "deadline", Deadline: &past, Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: a.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}}}
		require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "work"}, DependencyWait: &wait}))
		w, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "deadline"})
		require.NoError(t, err)
		require.Equal(t, jobdb.DependencyTimedOut, w.State)
		goalComplete(t, r, a, true)
		after, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "deadline"})
		require.NoError(t, err)
		require.Equal(t, w, after)
		b := goalSubmit(t, r, "b")
		exact := goalSubmit(t, r, "exact", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: b.JobKey.JobId}, Condition: jobdb.JobPrereqComplete})
		success := goalSubmit(t, r, "success", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: b.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess})
		require.Nil(t, goalLease(t, r, exact))
		require.NoError(t, r.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: b.JobKey}))
		for _, h := range []jobdb.JobHandle{exact, success} {
			outcome, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: h.JobKey, WaitID: "submission"})
			require.NoError(t, err)
			if h == exact {
				require.Equal(t, jobdb.DependencySatisfied, outcome.State)
			} else {
				require.Equal(t, jobdb.DependencyFailed, outcome.State)
				require.Error(t, outcome.Err())
			}
			require.NotNil(t, goalLease(t, r, h))
		}
		invalid := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "c2", JobID: "invalid", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil), Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: "a", GoalID: "retired"}, Condition: jobdb.JobPrereqSuccess}}}}
		_, err = celltest.Submit(r, ctx, invalid)
		require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
	})
}
