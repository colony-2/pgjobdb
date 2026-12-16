package pgjobdb

import (
	"context"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type CancelJobRequest struct {
	TenantID   TenantID
	JobID      JobID
	WorkerID   WorkerID
	Reason     string
	Superseded string
}

func CancelJob(ctx context.Context, db DB, req CancelJobRequest) error {
	if err := validateDB(ctx, db); err != nil {
		return err
	}
	if req.TenantID == "" || req.JobID == "" || req.WorkerID == "" {
		return fmt.Errorf("pgjobdb: cancel requires tenant, job, and worker ids")
	}
	if req.Superseded != "" {
		_, err := cancelLinked(ctx, db, jobdb.JobKey{TenantId: string(req.TenantID), JobId: string(req.JobID)}, req.Superseded, req.WorkerID, req.Reason, nil)
		return err
	}
	if err := AdmitProjectWrite(ctx, db, string(req.TenantID)); err != nil {
		return err
	}
	return withSettlementHints(ctx, db, string(req.TenantID), []string{string(req.JobID)}, func(query DB) error {
		var cancelled bool
		if err := query.QueryRowContext(ctx, `SELECT pgjobdb.cancel_native_job(
		$1, $2, $3, $4)`, string(req.TenantID), string(req.JobID),
			string(req.WorkerID), nilIfBlank(req.Reason)).Scan(&cancelled); err != nil {
			return err
		}
		if !cancelled {
			return fmt.Errorf("pgjobdb: cancel native job returned false")
		}
		return nil
	})
}
