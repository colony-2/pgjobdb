package integration_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/stretchr/testify/require"
)

func (f *availabilityFixture) databaseTime() time.Time {
	var now time.Time
	require.NoError(f.t, f.db.QueryRowContext(f.ctx, `SELECT clock_timestamp()`).Scan(&now))
	return now.UTC()
}
func (f *availabilityFixture) waitUntil(at time.Time) {
	remaining := at.Sub(f.databaseTime())
	if remaining < 0 {
		remaining = 0
	}
	require.Eventually(f.t, func() bool { return !f.databaseTime().Before(at) }, remaining+8*time.Second, 10*time.Millisecond)
}
func (f *availabilityFixture) deny(key jobdb.JobKey) {
	t := f.t
	for range 3 {
		before := f.databaseTime()
		l, err := f.backend.GetJobLease(f.ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "early", Routes: []jobdb.Route{{JobType: "child"}}})
		require.NoError(t, err)
		require.Nil(t, l, "targeted acquisition at %s", before)
		leases, err := f.client.PollWork(f.ctx, jobdb.PollWorkRequest{TenantId: "c2", WorkerID: "early", Routes: []jobdb.Route{{JobType: "child"}}, Limit: 1, MetadataEquals: []jobdb.MetadataPredicate{{Path: []string{"consumer"}, Values: []any{"consumer"}}}})
		require.NoError(t, err)
		require.Empty(t, leases, "poll at %s", before)
	}
}
func (f *availabilityFixture) complete(key jobdb.JobKey, success bool) {
	l, err := f.backend.GetJobLease(f.ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "producer", Routes: []jobdb.Route{{JobType: "child"}}})
	require.NoError(f.t, err)
	require.NotNil(f.t, l)
	chapter := jobdb.Chapter{Ordinal: 1, TaskType: "child", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`null`)}}}}
	status := "success"
	if !success {
		status = "failed_app"
		chapter.Body = jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.AppErrorOutcome{Error: jobdb.AppErrorPayload{Message: "expected prerequisite failure"}}}
	}
	require.NoError(f.t, l.Complete(f.ctx, jobdb.CompleteExecutionRequest{Status: status, Chapter: &chapter}))
}

func TestSubmissionAvailabilityGateMatrix(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	// Each case installs and reopens a real database. Bound fixture startup so
	// CPU and I/O contention cannot consume its observation window.
	fixtures := make(chan struct{}, 3)
	for _, route := range availabilityRoutes {
		for _, kind := range []string{"completion", "exact-success", "mixed"} {
			for _, timeFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/time-first=%v", route, kind, timeFirst), func(t *testing.T) {
					t.Parallel()
					fixtures <- struct{}{}
					defer func() { <-fixtures }()
					f := newAvailabilityFixture(t, newDSN(t))
					submit := f.submitter(route)
					kinds := []string{kind}
					if kind == "mixed" {
						kinds = []string{"completion", "exact-success"}
					}
					var producers []jobdb.JobHandle
					var deps []jobdb.Dependency
					for i, k := range kinds {
						p, err := f.backend.SubmitJob(f.ctx, availabilityRequest(fmt.Sprintf("producer-%d", i), nil))
						require.NoError(t, err)
						producers = append(producers, p)
						d := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: p.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}
						if k == "completion" {
							d.Condition = jobdb.JobPrereqComplete
						}

						deps = append(deps, d)
					}
					// Leave room for real installer verification on reopen while the
					// parallel matrix starts other databases. The assertions still
					// require observing both gates before this exact persisted time.
					original := f.databaseTime().Add(10 * time.Second).Truncate(time.Microsecond).Add(123 * time.Nanosecond)
					req := availabilityRequest("consumer", &original)
					req.Job.Dependencies = deps
					// Both consumers share a marker for bounded polling in this fixture.
					req.Job.Metadata = []byte(`{"consumer":"consumer"}`)
					h, err := submit(f.ctx, req)
					require.NoError(t, err)
					pollRequest := req
					pollRequest.Job.JobID = "consumer-poll"
					pollHandle, err := submit(f.ctx, pollRequest)
					require.NoError(t, err)
					effective := effectiveAvailability(original)
					f.assertReads(h.JobKey, effective)
					descriptor := ""
					if route != "native" {
						descriptor = f.descriptor(h.JobKey)
						require.Contains(t, descriptor, original.Format(time.RFC3339Nano))
					}
					f.deny(h.JobKey)
					if timeFirst {
						f.waitUntil(effective)
						f.deny(h.JobKey)
					} else {
						for i, p := range producers {
							f.complete(p.JobKey, true)
							if i < len(producers)-1 {
								f.deny(h.JobKey)
							}
						}
						require.True(t, f.databaseTime().Before(effective), "missed future observation")
						f.deny(h.JobKey)
					}
					f.reopen()
					f.assertReads(h.JobKey, effective)
					if !timeFirst {
						require.True(t, f.databaseTime().Before(effective), "missed persisted future observation")
					}
					f.deny(h.JobKey)
					if descriptor != "" {
						require.Equal(t, descriptor, f.descriptor(h.JobKey))
					}
					if timeFirst {
						for i, p := range producers {
							f.complete(p.JobKey, true)
							if i < len(producers)-1 {
								f.deny(h.JobKey)
							}
						}
					} else {
						f.waitUntil(effective)
					}
					var consumer jobdb.ExecutionLease
					require.Eventually(t, func() bool {
						var err error
						consumer, err = f.client.GetJobLease(f.ctx, jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "consumer", Routes: []jobdb.Route{{JobType: "child"}}})
						require.NoError(t, err)
						return consumer != nil
					}, 5*time.Second, 10*time.Millisecond)
					require.Equal(t, h, consumer.Job())
					polls, err := f.client.PollWork(f.ctx, jobdb.PollWorkRequest{TenantId: "c2", WorkerID: "poll-consumer", Routes: []jobdb.Route{{JobType: "child"}}, Limit: 1, MetadataEquals: []jobdb.MetadataPredicate{{Path: []string{"consumer"}, Values: []any{"consumer"}}}})
					require.NoError(t, err)
					require.Len(t, polls, 1)
					require.Equal(t, pollHandle, polls[0].Job())
					require.False(t, f.databaseTime().Before(effective))
					duplicate, err := f.backend.GetJobLease(f.ctx, jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "duplicate", Routes: []jobdb.Route{{JobType: "child"}}})
					require.NoError(t, err)
					require.Nil(t, duplicate)
					var saved time.Time
					require.NoError(t, f.db.QueryRowContext(f.ctx, `SELECT available_at FROM pgjobdb.jobs WHERE job_id=$1`, h.JobKey.JobId).Scan(&saved))
					require.True(t, effective.Equal(saved))
				})
			}
		}
	}
}

func TestSubmissionAvailabilityFailedDependencies(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	fixtures := make(chan struct{}, 3)
	for _, route := range availabilityRoutes {
		for _, kind := range []string{"completion", "exact-success"} {
			for _, timeFirst := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/time-first=%v", route, kind, timeFirst), func(t *testing.T) {
					t.Parallel()
					fixtures <- struct{}{}
					defer func() { <-fixtures }()
					f := newAvailabilityFixture(t, newDSN(t))
					f.nativeHistory = route == "native"
					submit := f.submitter(route)
					p, err := f.backend.SubmitJob(f.ctx, availabilityRequest("producer", nil))
					require.NoError(t, err)
					d := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: p.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}
					if kind == "completion" {
						d.Condition = jobdb.JobPrereqComplete
					}

					at := f.databaseTime().Add(10 * time.Second).Truncate(time.Microsecond).Add(123 * time.Nanosecond)
					req := availabilityRequest("consumer", &at)
					req.Job.Dependencies = []jobdb.Dependency{d}
					req.Job.Metadata = []byte(`{"consumer":"consumer"}`)
					h, err := submit(f.ctx, req)
					require.NoError(t, err)
					if timeFirst {
						f.waitUntil(effectiveAvailability(at))
					}
					f.complete(p.JobKey, false)

					f.reopen()
					if !timeFirst {
						require.True(t, f.databaseTime().Before(effectiveAvailability(at)), "missed failed-dependency future observation")
					}
					if kind == "completion" {
						if !timeFirst {
							f.deny(h.JobKey)
							f.waitUntil(effectiveAvailability(at))
						}
						l, err := f.backend.GetJobLease(f.ctx, jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "consumer", Routes: []jobdb.Route{{JobType: "child"}}})
						require.NoError(t, err)
						require.NotNil(t, l)
					} else {
						// A failed wait admits an administrative lease so the workflow can
						// record failure. It must never call the application.
						if !timeFirst {
							f.deny(h.JobKey)
						}
						f.waitUntil(effectiveAvailability(at))
						calls := 0
						worker := wf.ExecutionWorker{JobType: "child", Execute: func(wf.ExecutionContext, jobdb.JobData) (jobdb.JobData, error) {
							calls++
							return jobdb.NewTaskDataOrPanic(nil), nil
						}}
						var rt jobdb.ConsumerRuntime = f.backend
						if route == "http-put" || route == "http-parent" || route == "imported-submit-only" {
							rt = f.client
						}
						outcome, err := runGoalWorkflow(t, rt, h.JobKey, worker)
						require.NoError(t, err)
						require.Equal(t, wf.JobRunFailed, outcome.Status)
						require.Zero(t, calls)
						row, err := pgjobdb.GetJob(f.ctx, f.db, "c2", pgjobdb.JobID(h.JobKey.JobId))
						require.NoError(t, err)
						require.Equal(t, pgjobdb.JobStoreArchived, row.Store)
						require.NotNil(t, row.CompletionStatus)
						require.NotEqual(t, pgjobdb.CompletionSuccess, *row.CompletionStatus)
						f.deny(h.JobKey)
					}
				})
			}
		}
	}
}
