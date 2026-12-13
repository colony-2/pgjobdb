package pgjobdb

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func TestRetiredInputsRejectBeforeDatabaseAccess(t *testing.T) {
	ctx := context.Background()
	obsolete := []jobdb.Dependency{{Target: jobdb.DependencyTarget{GoalID: "retained"}, Condition: jobdb.JobPrereqSuccess}}
	for _, options := range []JobPreparation{{SelectedGoalID: "retained"}, {ShareGoal: true}, {Dependencies: obsolete}} {
		_, err := PrepareJob(ctx, nil, options)
		switch {
		case options.SelectedGoalID != "":
			require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
		case options.ShareGoal:
			require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
		default:
			require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
		}
	}
	_, err := SubmitJob(ctx, nil, SubmitJobRequest{SelectedGoalID: "retained"})
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	_, err = SubmitJob(ctx, nil, SubmitJobRequest{GoalID: "retained"})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	_, err = SubmitJob(ctx, nil, SubmitJobRequest{Dependencies: obsolete})
	require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
	_, err = ListJobs(ctx, nil, ListJobsOptions{GoalIDs: []string{"retained"}})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	_, err = ListLeaseEvents(ctx, nil, jobdb.ListLeaseEventsRequest{TenantID: "c2", GoalIDs: []string{"retained"}})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	_, err = ListDependencyWaits(ctx, nil, jobdb.ListDependencyWaitsRequest{TenantId: "c2", Target: &jobdb.DependencyTarget{GoalID: "retained"}})
	require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
	_, err = GetGoal(ctx, nil, jobdb.GoalKey{})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	_, err = FailGoal(ctx, nil, jobdb.FailGoalRequest{})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	_, err = ListGoals(ctx, nil, jobdb.ListGoalsRequest{})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
}

func TestExactWaitProjectionSeparatesHistoricalFailure(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name, target, failure string
		wantTyped             bool
	}{
		{"legacy goal", `{"goalId":"formerly-active"}`, `{"code":"goal_failed","goalId":"formerly-active","message":"retained"}`, false},
		{"exact", `{"jobId":"producer"}`, `{"code":"job_dependency_failed","jobId":"producer","message":"failed"}`, true},
		{"contradictory witness", `{"jobId":"producer"}`, `{"code":"job_dependency_failed","jobId":"other","message":"must not reveal"}`, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			stored := `{"jobKey":{"tenantId":"tenant","jobId":"consumer"},"waitId":"submission","state":"FAILED","failedDependencyIndex":0,"failure":` + test.failure + `,"dependencies":[{"target":` + test.target + `,"condition":"success","state":"FAILED","failure":` + test.failure + `}]}`
			wait, err := exactWaitProjection(ctx, []byte(stored))
			require.NoError(t, err)
			if test.wantTyped {
				var exact *jobdb.DependencyFailedError
				require.ErrorAs(t, wait.Err(), &exact)
				require.Equal(t, "producer", exact.Failure.JobID)
			} else {
				require.Nil(t, wait.Failure)
				var exact *jobdb.DependencyFailedError
				require.NotErrorAs(t, wait.Err(), &exact)
			}
		})
	}
}
