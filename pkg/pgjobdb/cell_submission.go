package pgjobdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/submissiontime"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/workhint"
)

func PrepareJob(ctx context.Context, db DB, req JobPreparation) (out PreparedJob, err error) {
	if req.SelectedGoalID != "" {
		return out, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if req.ShareGoal {
		return out, jobdb.ErrJobGoalSemanticsUnsupported
	}
	if err = jobdb.ValidateDependencies(req.Dependencies); err != nil {
		return
	}
	if err = submissiontime.ValidateDescriptor(req.Descriptor); err != nil {
		return
	}
	if req.Key.JobId != "" || req.RequestID != "" {
		out, err = replayPreparedJob(ctx, db, req)
		if err != nil || out.Published {
			return
		}
	}
	err = cellTx(ctx, db, req.Key.TenantId, func(tx *sql.Tx, s *cellstate.State) error {
		// Request-ID retries first recover the original tenant-wide job identity.
		if req.RequestID != "" && req.Key.JobId == "" {
			e := tx.QueryRowContext(ctx, `SELECT job_id FROM pgjobdb.job_preparations WHERE tenant_id=$1 AND request_id=$2`, req.Key.TenantId, req.RequestID).Scan(&req.Key.JobId)
			if e != nil && !errors.Is(e, sql.ErrNoRows) {
				return e
			}
		}
		target, e := resolvePreparation(ctx, tx, s, req)
		if e != nil {
			return e
		}
		if req.Target.CellID != "" && req.Target.CellID != target.CellID || req.Target.CellRepo != "" && req.Target.CellRepo != target.CellRepo {
			return jobdb.NewExistingJobMismatchError("cell ownership differs")
		}
		req.Target = target
		out, e = prepareJob(ctx, tx, req)
		if e != nil {
			return e
		}
		if out.Target.CellID != target.CellID {
			return jobdb.NewExistingJobMismatchError("cell identity differs")
		}
		if out.Target.CellRepo != target.CellRepo {
			return jobdb.ErrCellRepoMismatch
		}
		out.Target.Cell = target.Cell
		return nil
	})
	return
}

func replayPreparedJob(ctx context.Context, db DB, req JobPreparation) (out PreparedJob, err error) {
	deps := req.Dependencies
	if deps == nil {
		deps = []jobdb.Dependency{}
	}
	encoded, err := json.Marshal(deps)
	if err != nil {
		return out, err
	}
	_, leased := cellstate.Lease(ctx)
	err = withCellTxOptions(ctx, db, req.Key.TenantId, false, &sql.TxOptions{ReadOnly: !leased}, func(tx *sql.Tx, state *cellstate.State) error {
		var savedID, cellID, repo, mismatch string
		var equivalent bool
		queryErr := tx.QueryRowContext(ctx, `SELECT p.job_id,p.cell_id,p.cell_repo,
  p.selected_goal_id IS NULL AND NOT p.share_goal AND p.prior_job_id IS NOT DISTINCT FROM $4::text
  AND p.parent_job_id=$5 AND p.dependencies=$6::jsonb
  AND pgjobdb._exact_preparation_descriptor(p.descriptor)=pgjobdb._exact_preparation_descriptor($7)
  AND ($2::text IS NULL OR p.job_id=$2) AND ($3::text IS NULL OR p.request_id IS NOT DISTINCT FROM $3)
  AND NOT EXISTS (SELECT FROM pgjobdb.job_preparations candidate WHERE candidate.tenant_id=p.tenant_id AND candidate.request_id=$3 AND candidate.job_id<>p.job_id),
  pgjobdb._preparation_mismatch(pgjobdb._exact_preparation_descriptor(p.descriptor),pgjobdb._exact_preparation_descriptor($7))
 FROM pgjobdb.job_preparations p WHERE p.tenant_id=$1 AND p.published AND (p.job_id=$2 OR p.request_id=$3)
 ORDER BY p.job_id LIMIT 1`, req.Key.TenantId, nilIfBlank(req.Key.JobId), nilIfBlank(req.RequestID), nilIfBlank(req.PriorJobID),
			req.ParentJobID, string(encoded), req.Descriptor).Scan(&savedID, &cellID, &repo, &equivalent, &mismatch)
		if errors.Is(queryErr, sql.ErrNoRows) {
			return nil
		}
		if queryErr != nil {
			return queryErr
		}
		req.Key.JobId = savedID
		target, resolveErr := resolvePreparation(ctx, tx, state, req)
		if resolveErr != nil {
			return resolveErr
		}
		if target.CellID != cellID || req.Target.CellID != "" && req.Target.CellID != cellID {
			return jobdb.NewExistingJobMismatchError("cell identity differs")
		}
		if target.CellRepo != repo || req.Target.CellRepo != "" && req.Target.CellRepo != repo {
			return jobdb.ErrCellRepoMismatch
		}
		if !equivalent {
			return jobdb.NewExistingJobMismatchError(mismatch)
		}
		out = PreparedJob{Target: target, Key: req.Key, Published: true}
		return nil
	})
	return
}
func DiscardJobPreparation(ctx context.Context, db DB, key jobdb.JobKey) error {
	return cellTx(ctx, db, key.TenantId, func(tx *sql.Tx, _ *cellstate.State) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM pgjobdb.job_preparations WHERE tenant_id=$1 AND job_id=$2 AND NOT published AND selected_goal_id IS NULL`, key.TenantId, key.JobId)
		return err
	})
}
func SubmitJob(ctx context.Context, db DB, req SubmitJobRequest) (out *SubmitJobResult, err error) {
	if req.SelectedGoalID != "" {
		return nil, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if req.GoalID != "" || req.ShareGoal {
		return nil, jobdb.ErrJobGoalSemanticsUnsupported
	}
	if source := req.RestartSource; source != nil && (source.Validate() != nil || source.TenantId != string(req.TenantID) || source.JobId == string(req.JobID)) {
		return nil, jobdb.NewExistingJobMismatchError("invalid restart source")
	}
	if err = jobdb.ValidateDependencies(req.Dependencies); err != nil {
		return
	}
	var ready bool
	source := workhint.FromContext(ctx)
	_, owned := db.(*sql.DB)
	tenant, route := string(req.TenantID), jobdb.Route{JobType: string(req.JobType)}
	err = cellTx(ctx, db, tenant, func(tx *sql.Tx, s *cellstate.State) error {
		prep := JobPreparation{Key: jobdb.JobKey{TenantId: string(req.TenantID), JobId: string(req.JobID)}, Cell: req.Cell, CellRepo: req.CellRepo, ParentJobID: string(req.Runtime.ParentJobID)}
		var prior sql.NullString
		var descriptor []byte
		e := tx.QueryRowContext(ctx, `SELECT requested_cell,requested_repo,cell_id,cell_name,cell_repo,parent_job_id,prior_job_id,descriptor FROM pgjobdb.job_preparations WHERE tenant_id=$1 AND job_id=$2`, req.TenantID, req.JobID).Scan(&prep.Cell, &prep.CellRepo, &prep.Target.CellID, &prep.Target.Cell, &prep.Target.CellRepo, &prep.ParentJobID, &prior, &descriptor)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		prep.PriorJobID = prior.String
		if err := jobdb.ValidateCellName(req.Cell); err != nil {
			return err
		}
		requested := prep
		requested.Cell = req.Cell
		requested.CellRepo = req.CellRepo
		requestTarget, e := resolvePreparation(ctx, tx, s, requested)
		if e != nil {
			return e
		}
		target, e := resolvePreparation(ctx, tx, s, prep)
		if e != nil {
			return e
		}
		if requestTarget.Cell != target.Cell || requestTarget.CellRepo != target.CellRepo {
			return jobdb.NewExistingJobMismatchError("cell identity or repo differs")
		}
		if prep.Target.CellRepo != "" && prep.Target.CellRepo != target.CellRepo {
			return jobdb.ErrCellRepoMismatch
		}
		if req.Target.CellID != "" && req.Target.CellID != target.CellID {
			return jobdb.NewExistingJobMismatchError("cell identity differs")
		}
		if req.Target.CellRepo != "" && req.Target.CellRepo != target.CellRepo {
			return jobdb.ErrCellRepoMismatch
		}
		if prep.Target.CellID != "" && prep.Target.CellID != target.CellID {
			return jobdb.NewExistingJobMismatchError("cell identity differs")
		}
		req.Target = target
		out, e = submitJob(ctx, tx, req)
		if e == nil && out.Created && len(descriptor) != 0 {
			e = publishHandoff(ctx, tx, prep.Key, descriptor)
		}
		if e == nil && out.Created && owned && source.Interested(tenant, route) {
			ready = submitWorkReady(ctx, tx, tenant, string(out.JobID))
		}
		return e
	})
	if err != nil {
		out = nil
	} else if ready {
		source.Publish(tenant, route)
	}
	return
}
