package pgjobdb

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/submissiontime"
	"github.com/lib/pq"
)

// SubmitJob stores immutable JobDB facts and the initial scheduler route in
// one database transaction. A matching active job ID is idempotent.
func submitJob(ctx context.Context, db DB, req SubmitJobRequest) (*SubmitJobResult, error) {
	if err := validateDB(ctx, db); err != nil {
		return nil, err
	}
	if req.TenantID == "" || req.JobID == "" || req.WorkerID == "" || !validTypeName(req.JobType) {
		return nil, fmt.Errorf("pgjobdb: tenant, job, worker, and job type are required")
	}
	if req.RunPolicy.Retry.InitialIntervalMillis < 0 ||
		req.RunPolicy.Retry.MaximumIntervalMillis < 0 ||
		req.RunPolicy.Retry.MaximumAttempts < 0 ||
		req.RunPolicy.Retry.BackoffCoefficient < 0 {
		return nil, fmt.Errorf("pgjobdb: run policy retry values must be non-negative")
	}
	if req.RunPolicy.InvocationTimeoutMillis != nil && *req.RunPolicy.InvocationTimeoutMillis < 0 {
		return nil, fmt.Errorf("pgjobdb: invocation timeout must be non-negative")
	}
	if req.RunPolicy.TotalTimeoutMillis != nil && *req.RunPolicy.TotalTimeoutMillis < 0 {
		return nil, fmt.Errorf("pgjobdb: total timeout must be non-negative")
	}
	effective, err := submissiontime.Effective(req.AvailableAt)
	if err != nil {
		return nil, err
	}
	policy, err := json.Marshal(req.RunPolicy)
	if err != nil {
		return nil, fmt.Errorf("pgjobdb: encode run policy: %w", err)
	}
	appMetadata := req.AppMetadata
	if len(appMetadata) == 0 {
		appMetadata = json.RawMessage(`{}`)
	}
	if !isJSONObject(appMetadata) {
		return nil, fmt.Errorf("pgjobdb: app metadata must be a JSON object")
	}
	mode, value, _, err := clientUpdateArgs(req.ClientPayloadUpdate, true)
	if err != nil {
		return nil, err
	}
	waitFor := make([]string, 0, len(req.WaitFor))
	for _, id := range req.WaitFor {
		if id == "" || id == req.JobID {
			return nil, fmt.Errorf("pgjobdb: wait for job id must be nonempty and distinct from job id")
		}
		waitFor = append(waitFor, string(id))
	}
	if err := jobdb.ValidateDependencies(req.Dependencies); err != nil {
		return nil, err
	}
	deps := req.Dependencies
	if deps == nil {
		deps = []jobdb.Dependency{}
	}
	dependencies, err := json.Marshal(deps)
	if err != nil {
		return nil, err
	}
	cellPayload := struct {
		jobdb.ResolvedCell
		RestartSourceJobID string `json:"restartSourceJobId,omitempty"`
	}{ResolvedCell: req.Target}
	if req.RestartSource != nil {
		cellPayload.RestartSourceJobID = req.RestartSource.JobId
	}
	cell, err := json.Marshal(cellPayload)
	if err != nil {
		return nil, err
	}
	var result SubmitJobResult
	var returnedID string
	query := `SELECT job_id, created FROM pgjobdb.submit_native_job($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)`
	args := []any{string(req.TenantID), string(req.JobID), string(req.WorkerID), string(req.JobType), string(policy), string(appMetadata), nilIfBlank(req.Runtime.SchemaHash), nilIfBlank(string(req.Runtime.ParentJobID)), pq.Array(waitFor), optionalTime(effective), optionalTime(req.ExpiresAt), mode, value, nilIfBlank(req.GoalID), req.ShareGoal, string(dependencies), string(cell), nilIfBlank(req.SelectedGoalID), nilIfBlank(req.AppendKey), req.AppendGeneration}
	err = db.QueryRowContext(ctx, query, args...).Scan(&returnedID, &result.Created)
	if err != nil {
		if pgErr, ok := err.(*pq.Error); ok && pgErr.Code == "JDL01" {
			return nil, ErrJobDeleted
		}
		return nil, goalError(clientPayloadError(err))
	}
	result.JobID = JobID(returnedID)
	return &result, nil
}

func nilIfBlank(value string) any {
	if value == "" {
		return nil
	}
	return value
}
