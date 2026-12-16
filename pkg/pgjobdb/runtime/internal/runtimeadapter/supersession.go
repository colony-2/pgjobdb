package runtimeadapter

import (
	"context"
	"database/sql"
	"errors"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/workhint"
)

type SupersessionScheduler struct{ Scheduler }

var _ runtimecore.SupersessionScheduler = SupersessionScheduler{}

func (s SupersessionScheduler) LoadHandoff(ctx context.Context, key jobdb.JobKey, requestID string) (runtimecore.HandoffReceipt, error) {
	return pgjobdb.LoadHandoff(ctx, s.DB, key, requestID)
}

func (s SupersessionScheduler) VisibleJob(ctx context.Context, key jobdb.JobKey) error {
	return pgjobdb.VisibleJob(ctx, s.DB, key)
}

func (s SupersessionScheduler) CancelHandoff(ctx context.Context, receipt runtimecore.HandoffReceipt) (jobdb.SupersedeStatus, error) {
	return pgjobdb.CancelHandoff(workhint.WithSource(ctx, s.Source), s.DB, receipt)
}

func (s SupersessionScheduler) GetJob(ctx context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	stored, err := s.Scheduler.GetJob(ctx, key)
	if err != nil {
		return stored, err
	}
	err = s.DB.QueryRowContext(ctx, `SELECT successor_id FROM pgjobdb_supersession.links WHERE tenant_id=$1 AND predecessor_id=$2`, key.TenantId, key.JobId).Scan(&stored.Superseded)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return stored, err
}

func (s SupersessionScheduler) ListJobs(ctx context.Context, req runtimecore.ListJobsRequest) (runtimecore.ListJobsResponse, error) {
	return s.Scheduler.listJobs(ctx, req, pgjobdb.ListJobSummariesWithSupersession)
}
