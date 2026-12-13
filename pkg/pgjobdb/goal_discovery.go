package pgjobdb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/lib/pq"
)

func ListGoals(context.Context, DB, jobdb.ListGoalsRequest) (jobdb.ListGoalsResponse, error) {
	return jobdb.ListGoalsResponse{}, jobdb.ErrJobGoalSemanticsUnsupported
}

func ListDependencyWaits(ctx context.Context, db DB, req jobdb.ListDependencyWaitsRequest) (jobdb.ListDependencyWaitsResponse, error) {
	out := jobdb.ListDependencyWaitsResponse{Waits: []jobdb.DependencyWaitInfo{}}
	if err := req.Validate(); err != nil {
		return out, err
	}
	if req.Target != nil {
		if req.Target.GoalID != "" || req.Target.JobID == "" {
			return out, jobdb.ErrInvalidDependency
		}
		if !readableWaitJob(ctx, req.TenantId, req.Target.JobID) {
			return out, jobdb.ErrCellForbidden
		}
	}
	if req.ConsumerJobID != "" && !readableWaitJob(ctx, req.TenantId, req.ConsumerJobID) {
		return out, jobdb.ErrCellForbidden
	}
	if err := validateDB(ctx, db); err != nil {
		return out, err
	}
	size := jobdb.DiscoveryPageSize(req.PageSize)
	filter := req
	filter.PageToken = ""
	filter.PageSize = 0
	scope, err := jobdb.DiscoveryPageScope(filter)
	if err != nil {
		return out, err
	}
	after, err := jobdb.DecodeDiscoveryPage(req.PageToken, scope, 2)
	if err != nil {
		return out, err
	}
	args := []any{req.TenantId, after[0], after[1]}
	where := []string{"w.tenant_id=$1", `(w.job_id COLLATE "C",w.wait_id COLLATE "C")>($2,$3)`}
	bind := func(v any) string { args = append(args, v); return fmt.Sprintf("$%d", len(args)) }
	from := "pgjobdb.dependency_waits w JOIN pgjobdb.job_facts f USING(tenant_id,job_id)"
	where = append(where, "f.hidden_at IS NULL")
	if req.ConsumerJobID != "" {
		where = append(where, "w.job_id="+bind(req.ConsumerJobID))
	}
	projected := []string{"true"}
	if req.Target != nil {
		from += " JOIN pgjobdb.dependency_targets t USING(tenant_id,job_id,wait_id)"
		where = append(where, "w.state='PENDING'", "t.target_kind='job'", "t.target_id="+bind(req.Target.JobID),
			"EXISTS (SELECT FROM pgjobdb.job_facts target WHERE target.tenant_id=w.tenant_id AND target.job_id=t.target_id AND target.hidden_at IS NULL)")
		target, _ := json.Marshal(req.Target)
		projected = append(projected, "outcome->>'state'='PENDING'", "EXISTS(SELECT 1 FROM jsonb_array_elements(outcome->'dependencies') d WHERE d->>'state'='PENDING' AND d->'target'="+bind(string(target))+"::jsonb)")
	}
	if len(req.States) > 0 {
		states := []string{}
		for _, s := range req.States {
			states = append(states, string(s))
		}
		projected = append(projected, "outcome->>'state'=ANY("+bind(pq.Array(states))+"::text[])")
	}
	limit := bind(size + 1)
	query := "WITH candidates AS NOT MATERIALIZED (SELECT w.job_id,w.wait_id,pgjobdb._evaluate_wait(w.outcome,statement_timestamp()) outcome FROM " + from + " WHERE " + strings.Join(where, " AND ") + ") SELECT job_id,wait_id,outcome FROM candidates WHERE " + strings.Join(projected, " AND ") + ` ORDER BY job_id COLLATE "C",wait_id COLLATE "C" LIMIT ` + limit
	for len(out.Waits) <= size {
		rows, err := db.QueryContext(ctx, query, args...)
		if err != nil {
			return out, goalError(err)
		}
		type waitRow struct {
			jobID, waitID string
			raw           []byte
		}
		var batch []waitRow
		for rows.Next() {
			var row waitRow
			if err = rows.Scan(&row.jobID, &row.waitID, &row.raw); err != nil {
				rows.Close()
				return out, err
			}
			batch = append(batch, row)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return out, err
		}
		for _, row := range batch {
			args[1], args[2] = row.jobID, row.waitID
			if !readableWaitJob(ctx, req.TenantId, row.jobID) {
				continue
			}
			wait, err := exactWaitProjection(ctx, row.raw)
			if err != nil {
				return out, err
			}
			out.Waits = append(out.Waits, wait)
			if len(out.Waits) > size {
				break
			}
		}
		if len(batch) < size+1 {
			break
		}
	}
	if len(out.Waits) > size {
		out.Waits = out.Waits[:size]
		last := out.Waits[size-1]
		out.NextPageToken = jobdb.EncodeDiscoveryPage(scope, last.JobKey.JobId, last.WaitID)
	}
	return out, nil
}

// BlockingDependencyWait uses the scheduler-owned current wait pointer.
func BlockingDependencyWait(ctx context.Context, db DB, key jobdb.JobKey) (*jobdb.DependencyWaitInfo, error) {
	rows, err := db.QueryContext(ctx, `SELECT pgjobdb.dependency_wait_info(tenant_id,job_id,dependency_wait_id) FROM pgjobdb.jobs WHERE tenant_id=$1 AND job_id=$2 AND dependency_wait_id IS NOT NULL`, key.TenantId, key.JobId)
	if err != nil {
		return nil, goalError(err)
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err()
	}
	var raw []byte
	if err = rows.Scan(&raw); err != nil {
		return nil, err
	}
	w, err := exactWaitProjection(ctx, raw)
	if err != nil {
		return nil, err
	}
	if w.State != jobdb.DependencyPending {
		return nil, nil
	}
	return &w, nil
}

func readableWaitJob(ctx context.Context, tenant, id string) bool {
	return id != "" && jobdb.AuthorizeDependencyRead(ctx, jobdb.JobKey{TenantId: tenant, JobId: id}) == nil
}

func exactWaitProjection(ctx context.Context, raw []byte) (jobdb.DependencyWaitInfo, error) {
	var stored struct {
		jobdb.DependencyWaitInfo
		Dependencies []struct {
			jobdb.DependencyResolution
			Target  jobdb.DependencyTarget `json:"target"`
			Failure *jobdb.GoalFailure     `json:"failure"`
		} `json:"dependencies"`
		Failure *jobdb.GoalFailure `json:"failure"`
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	wait := stored.DependencyWaitInfo
	failedIndex := wait.FailedDependencyIndex
	wait.FailedDependencyIndex = nil
	wait.Dependencies = make([]jobdb.DependencyResolution, 0, len(stored.Dependencies))
	for index, entry := range stored.Dependencies {
		if entry.Target.GoalID != "" || !readableWaitJob(ctx, wait.JobKey.TenantId, entry.Target.JobID) {
			continue
		}
		if entry.SatisfiedByJobID != "" && !readableWaitJob(ctx, wait.JobKey.TenantId, entry.SatisfiedByJobID) {
			continue
		}
		edge := entry.DependencyResolution
		edge.Target.JobID = entry.Target.JobID
		edge.Failure = projectExactFailure(entry.Failure, entry.Target.JobID)
		if failedIndex != nil && *failedIndex == index && wait.State == jobdb.DependencyFailed && edge.State == jobdb.DependencyFailed {
			visibleIndex := len(wait.Dependencies)
			wait.FailedDependencyIndex = &visibleIndex
			wait.Failure = projectExactFailure(stored.Failure, entry.Target.JobID)
		}
		wait.Dependencies = append(wait.Dependencies, edge)
	}
	normalizeDiscoveryWait(&wait)
	return wait, nil
}

func projectExactFailure(failure *jobdb.GoalFailure, jobID string) *jobdb.DependencyFailure {
	if failure == nil || failure.Code != "job_dependency_failed" || failure.JobID != jobID || failure.GoalID != "" || len(failure.NonTerminalJobIDs)+len(failure.TerminalJobIDs) != 0 {
		return nil
	}
	return &jobdb.DependencyFailure{Code: failure.Code, JobID: failure.JobID, Message: failure.Message}
}

func normalizeDiscoveryGoal(g *jobdb.GoalInfo) {
	g.CreatedAt = g.CreatedAt.UTC()
	g.UpdatedAt = g.UpdatedAt.UTC()
	if g.ClosedAt != nil {
		v := g.ClosedAt.UTC()
		g.ClosedAt = &v
	}
	if g.Failure != nil {
		g.Failure.FailedAt = g.Failure.FailedAt.UTC()
	}
}
func normalizeDiscoveryWait(w *jobdb.DependencyWaitInfo) {
	if w.Deadline != nil {
		v := w.Deadline.UTC()
		w.Deadline = &v
	}
}
