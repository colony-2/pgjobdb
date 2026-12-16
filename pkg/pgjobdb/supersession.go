package pgjobdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

func publishHandoff(ctx context.Context, tx *sql.Tx, key jobdb.JobKey, descriptor []byte) error {
	var header struct{ Kind string }
	if err := json.Unmarshal(descriptor, &header); err != nil || (header.Kind != "submit" && header.Kind != "restart") {
		return nil
	}
	var saved struct {
		Principal string
		Job       struct{ Supersede string }
	}
	if err := json.Unmarshal(descriptor, &saved); err != nil {
		return err
	}
	if saved.Job.Supersede == "" {
		return nil
	}
	if saved.Principal == "" {
		return jobdb.ErrCellForbidden
	}
	if err := visibleJob(ctx, tx, jobdb.JobKey{TenantId: key.TenantId, JobId: saved.Job.Supersede}, true); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SET LOCAL synchronous_commit=on`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO pgjobdb_supersession.handoffs
		(tenant_id,successor_id,predecessor_id,principal) VALUES ($1,$2,$3,$4)`,
		key.TenantId, key.JobId, saved.Job.Supersede, saved.Principal)
	return err
}

func LoadHandoff(ctx context.Context, db DB, key jobdb.JobKey, requestID string) (receipt runtimecore.HandoffReceipt, err error) {
	if key.JobId == "" && requestID == "" {
		return receipt, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT h.successor_id,h.predecessor_id,h.principal,h.outcome,
		($2='' OR p.job_id=$2) AND ($3='' OR p.request_id IS NOT DISTINCT FROM $3)
		FROM pgjobdb_supersession.handoffs h JOIN pgjobdb.job_preparations p
		ON p.tenant_id=h.tenant_id AND p.job_id=h.successor_id
		WHERE h.tenant_id=$1 AND (p.job_id=$2 OR p.request_id=$3)`, key.TenantId, key.JobId, requestID)
	if err != nil {
		return receipt, err
	}
	defer rows.Close()
	for rows.Next() {
		var equivalent bool
		if err := rows.Scan(&receipt.Key.JobId, &receipt.Intent.PreviousJobID, &receipt.Intent.Principal, &receipt.Status, &equivalent); err != nil {
			return runtimecore.HandoffReceipt{}, err
		}
		if !equivalent {
			return runtimecore.HandoffReceipt{}, jobdb.NewExistingJobMismatchError("handoff destination or request ID differs")
		}
		receipt.Key.TenantId = key.TenantId
	}
	return receipt, rows.Err()
}

func VisibleJob(ctx context.Context, db DB, key jobdb.JobKey) error {
	return visibleJob(ctx, db, key, false)
}

func visibleJob(ctx context.Context, db DB, key jobdb.JobKey, lock bool) error {
	query := `SELECT true FROM pgjobdb.job_facts WHERE tenant_id=$1 AND job_id=$2 AND hidden_at IS NULL AND record_kind='EXECUTION'`
	if lock {
		query += ` FOR SHARE`
	}
	var found bool
	err := db.QueryRowContext(ctx, query, key.TenantId, key.JobId).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return jobdb.ErrJobNotFound
	}
	return err
}

func CancelHandoff(ctx context.Context, db DB, receipt runtimecore.HandoffReceipt) (jobdb.SupersedeStatus, error) {
	return cancelLinked(ctx, db, jobdb.JobKey{TenantId: receipt.Key.TenantId, JobId: receipt.Intent.PreviousJobID},
		receipt.Key.JobId, "supersession", "superseded", &receipt)
}

func cancelLinked(ctx context.Context, db DB, previous jobdb.JobKey, replacement string, worker WorkerID, reason string, receipt *runtimecore.HandoffReceipt) (status jobdb.SupersedeStatus, err error) {
	next := jobdb.JobKey{TenantId: previous.TenantId, JobId: replacement}
	if next.Validate() != nil || previous.Validate() != nil || previous == next {
		return "", jobdb.ErrInvalidDependency
	}
	targets := []string{previous.JobId}
	capture := watchSettlement(ctx, db, previous.TenantId, targets)
	var ready []jobdb.Route
	err = cellTx(ctx, db, previous.TenantId, func(tx *sql.Tx, _ *cellstate.State) error {
		if receipt != nil {
			var intent runtimecore.HandoffIntent
			err := tx.QueryRowContext(ctx, `SELECT predecessor_id,principal,outcome FROM pgjobdb_supersession.handoffs
				WHERE tenant_id=$1 AND successor_id=$2 FOR UPDATE`, next.TenantId, next.JobId).
				Scan(&intent.PreviousJobID, &intent.Principal, &status)
			if errors.Is(err, sql.ErrNoRows) || err == nil && intent != receipt.Intent {
				return jobdb.ErrSubmissionReceiptUnavailable
			}
			if err != nil || status != "" {
				return err
			}
		}
		if err := visibleJob(ctx, tx, previous, true); err != nil {
			return err
		}
		if err := visibleJob(ctx, tx, next, true); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `SET LOCAL synchronous_commit=on`); err != nil {
			return err
		}
		var live bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pgjobdb.jobs WHERE tenant_id=$1 AND job_id=$2 AND route_job_type IS NOT NULL)`, previous.TenantId, previous.JobId).Scan(&live); err != nil {
			return err
		}
		status = jobdb.SupersedeAlreadyFinished
		if live {
			capture.read(ctx, tx, targets)
			if err := CancelJob(ctx, tx, CancelJobRequest{TenantID: TenantID(previous.TenantId), JobID: JobID(previous.JobId), WorkerID: worker, Reason: reason}); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO pgjobdb_supersession.links VALUES ($1,$2,$3)`, previous.TenantId, previous.JobId, next.JobId); err != nil {
				return err
			}
			status = jobdb.SupersedeCancelled
			ready = capture.ready(ctx, tx)
		} else {
			var same bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pgjobdb_supersession.links WHERE tenant_id=$1 AND predecessor_id=$2 AND successor_id=$3)`, previous.TenantId, previous.JobId, next.JobId).Scan(&same); err != nil {
				return err
			}
			if same {
				status = jobdb.SupersedeCancelled
			}
		}
		_, err := tx.ExecContext(ctx, `UPDATE pgjobdb_supersession.handoffs SET outcome=$4
			WHERE tenant_id=$1 AND successor_id=$2 AND predecessor_id=$3 AND outcome=''`,
			next.TenantId, next.JobId, previous.JobId, status)
		return err
	})
	if err != nil {
		return "", err
	}
	capture.publish(ready)
	return status, nil
}
