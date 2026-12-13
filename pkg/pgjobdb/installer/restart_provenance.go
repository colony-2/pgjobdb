package installer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type restartLink struct {
	TenantID   string `json:"tenantId"`
	JobID      string `json:"jobId"`
	PriorJobID string `json:"priorJobId"`
}

func planRestartLinks(ctx context.Context, tx *sql.Tx) ([]restartLink, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.tenant_id,p.job_id,p.prior_job_id,p.parent_job_id,p.descriptor,
 p.dependencies=dest.initial_dependencies AND dest.record_kind='EXECUTION' AND src.record_kind='EXECUTION' AND src.created_at<=dest.created_at
 FROM pgjobdb.job_preparations p
 JOIN pgjobdb.job_facts dest ON (dest.tenant_id,dest.job_id)=(p.tenant_id,p.job_id)
 LEFT JOIN pgjobdb.job_facts src ON (src.tenant_id,src.job_id)=(p.tenant_id,p.prior_job_id)
 WHERE p.published AND p.prior_job_id IS NOT NULL
 ORDER BY p.tenant_id COLLATE "C",p.job_id COLLATE "C"`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var links []restartLink
	for rows.Next() {
		var link restartLink
		var descriptor, parent string
		var matches sql.NullBool
		if err = rows.Scan(&link.TenantID, &link.JobID, &link.PriorJobID, &parent, &descriptor, &matches); err != nil {
			return nil, err
		}
		var operation struct {
			Kind   string
			Parent string
			Job    struct {
				PriorJobKey jobdb.JobKey
				JobID       string
			}
		}
		if json.Unmarshal([]byte(descriptor), &operation) != nil || operation.Kind == "" {
			continue
		}
		prior := jobdb.JobKey{TenantId: link.TenantID, JobId: link.PriorJobID}
		if operation.Kind != "restart" || operation.Job.PriorJobKey != prior || prior.Validate() != nil ||
			operation.Parent != parent || (operation.Job.JobID != "" && operation.Job.JobID != link.JobID) || !matches.Bool {
			return nil, fmt.Errorf("pgjobdb: contradictory committed restart evidence for %s/%s (recorded source %s)", link.TenantID, link.JobID, link.PriorJobID)
		}
		links = append(links, link)
	}
	return links, rows.Err()
}
