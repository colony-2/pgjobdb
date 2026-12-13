package pgjobdb

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

// JobListSummary is deliberately independent of JobDetail: listing never needs
// membership enumeration or evaluated dependency explanations. Stored payloads,
// policy, task coordinates, prerequisites, and completion detail are included.
type JobListSummary struct {
	Superseded           string                           `json:"superseded,omitempty"`
	CrashBudgetRemaining *int64                           `json:"crash_budget_remaining"`
	ResourceBackoff      *jobdb.ResourceBackoffCapability `json:"resource_backoff"`
	ResourceResume       *jobdb.ResourceResume            `json:"resource_resume"`

	RecordKind            jobdb.JobRecordKind          `json:"record_kind"`
	TerminalFailure       *jobdb.GoalFailure           `json:"terminal_failure"`
	AppendKey             string                       `json:"append_key"`
	Cell                  string                       `json:"cell"`
	CellID                string                       `json:"cell_id"`
	CellRepo              string                       `json:"cell_repo"`
	TenantID              TenantID                     `json:"tenant_id"`
	JobID                 JobID                        `json:"job_id"`
	GoalID                string                       `json:"goal_id"`
	Store                 JobStore                     `json:"store"`
	Status                JobStatus                    `json:"status"`
	JobType               JobType                      `json:"job_type"`
	RouteJobType          JobType                      `json:"route_job_type"`
	WorkKind              WorkKind                     `json:"work_kind"`
	TaskType              TaskType                     `json:"task_type"`
	ResumeJobType         JobType                      `json:"resume_job_type"`
	TaskInputOrdinal      *int64                       `json:"task_input_ordinal"`
	TaskOutputOrdinal     *int64                       `json:"task_output_ordinal"`
	TaskInputHash         string                       `json:"task_input_hash"`
	RunPolicy             RunPolicy                    `json:"run_policy"`
	WaitFor               []JobID                      `json:"wait_for"`
	AppMetadata           json.RawMessage              `json:"app_metadata"`
	SchemaHash            string                       `json:"schema_hash"`
	ParentJobID           JobID                        `json:"parent_job_id"`
	CreatedAt             time.Time                    `json:"created_at"`
	AvailableAt           time.Time                    `json:"available_at"`
	ExpiresAt             *time.Time                   `json:"expires_at"`
	LeaseExpiresAt        *time.Time                   `json:"lease_expires_at"`
	LastLeaseUpdatedAt    *time.Time                   `json:"last_lease_updated_at"`
	ArchivedAt            *time.Time                   `json:"archived_at"`
	CancelRequested       bool                         `json:"cancel_requested"`
	CompletionStatus      *CompletionStatus            `json:"completion_status"`
	CompletionDetail      *string                      `json:"completion_detail"`
	ClientPayload         json.RawMessage              `json:"-"`
	ClientPayloadRevision int64                        `json:"client_payload_revision"`
	BlockingWaitSummary   *jobdb.DependencyWaitSummary `json:"blocking_wait_summary"`
}

type ListJobSummariesResult struct {
	Jobs          []JobListSummary
	NextPageToken string
}

//go:embed compact_job_lists.sql
var compactJobListSQL string

var compactJobListSupersessionSQL = strings.NewReplacer(
	"/* supersession fields */", "'superseded',l.successor_id,",
	"/* supersession join */", "LEFT JOIN pgjobdb_supersession.links l ON l.tenant_id=n.tenant_id AND l.predecessor_id=n.job_id AND n.hidden_at IS NULL",
).Replace(compactJobListSQL)

// ListJobSummaries fetches stored fields with one set-based query, without
// enrichment. Dependency deadlines use the same time as job eligibility.
func ListJobSummaries(ctx context.Context, db DB, opts ListJobsOptions) (*ListJobSummariesResult, error) {
	return listJobSummaries(ctx, db, opts, compactJobListSQL)
}

// ListJobSummariesWithSupersession includes the raw immediate link for an
// adapter that has verified storage and will apply exact-job read authorization.
func ListJobSummariesWithSupersession(ctx context.Context, db DB, opts ListJobsOptions) (*ListJobSummariesResult, error) {
	return listJobSummaries(ctx, db, opts, compactJobListSupersessionSQL)
}

func listJobSummaries(ctx context.Context, db DB, opts ListJobsOptions, query string) (*ListJobSummariesResult, error) {
	page, err := listJobs(ctx, db, opts, query, func(rows *sql.Rows) (JobListSummary, error) {
		var item JobListSummary
		// Keep the payload outside the JSONB summary to preserve its raw JSON.
		var raw, payload []byte
		if err := rows.Scan(&raw, &payload); err != nil {
			return item, err
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return item, fmt.Errorf("pgjobdb: decode job summary: %w", err)
		}
		if item.TerminalFailure != nil {
			item.TerminalFailure.FailedAt = item.TerminalFailure.FailedAt.UTC()
		}
		item.CreatedAt = item.CreatedAt.UTC()
		item.AvailableAt = item.AvailableAt.UTC()
		item.ExpiresAt = utcTimeCopy(item.ExpiresAt)
		item.LeaseExpiresAt = utcTimeCopy(item.LeaseExpiresAt)
		item.LastLeaseUpdatedAt = utcTimeCopy(item.LastLeaseUpdatedAt)
		item.ArchivedAt = utcTimeCopy(item.ArchivedAt)
		item.ClientPayload = payload
		if item.BlockingWaitSummary != nil && item.BlockingWaitSummary.Deadline != nil {
			deadline := item.BlockingWaitSummary.Deadline.UTC()
			item.BlockingWaitSummary.Deadline = &deadline
		}
		return item, nil
	}, func(j JobListSummary) jobCursor {
		return jobCursor{CreatedAt: j.CreatedAt, TenantID: j.TenantID, JobID: j.JobID}
	})
	if err != nil {
		return nil, err
	}
	return &ListJobSummariesResult{Jobs: page.Jobs, NextPageToken: page.NextPageToken}, nil
}
