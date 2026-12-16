package pgjobdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/workhint"
	"github.com/lib/pq"
)

const (
	hintTargets = 8
	hintRoutes  = 8
)

type workHintCapture struct {
	source *workhint.Source
	tenant string
	routes []jobdb.Route
	jobs   []string
	before time.Time
}

func watchSettlement(ctx context.Context, db DB, tenant string, targets []string) workHintCapture {
	if _, owned := db.(*sql.DB); !owned || len(targets) == 0 || len(targets) > hintTargets {
		return workHintCapture{}
	}
	source := workhint.FromContext(ctx)
	routes, interested := source.Routes(tenant, hintRoutes)
	if !interested {
		return workHintCapture{}
	}
	return workHintCapture{source: source, tenant: tenant, routes: routes}
}

// optionalHintRead rolls back both statement failures and temporary planner
// settings. The transaction context still governs normal mutation cancellation.
func optionalHintRead(ctx context.Context, tx *sql.Tx, read func() error) bool {
	if _, err := tx.ExecContext(ctx, `SAVEPOINT work_hint_read`); err != nil {
		return false
	}
	_, err := tx.ExecContext(ctx, `SELECT set_config('statement_timeout',
		CASE WHEN current_setting('statement_timeout')::interval BETWEEN interval '1ms' AND interval '25ms'
		THEN current_setting('statement_timeout') ELSE '25ms' END, true),
		set_config('enable_seqscan','off',true), set_config('enable_bitmapscan','off',true)`)
	if err == nil {
		err = read()
	}
	cleanup := context.WithoutCancel(ctx)
	_, rollbackErr := tx.ExecContext(cleanup, `ROLLBACK TO SAVEPOINT work_hint_read`)
	_, releaseErr := tx.ExecContext(cleanup, `RELEASE SAVEPOINT work_hint_read`)
	return err == nil && rollbackErr == nil && releaseErr == nil
}

// Bound each target index walk and each stored-route page independently.
// Array overlap is deliberately outside the page limit; it has no element index.
const captureWorkHints = `
WITH stamp AS MATERIALIZED (SELECT pgjobdb.scheduler_now() AS at),
routes AS MATERIALIZED (SELECT * FROM jsonb_to_recordset($3) AS r(job_type text, task_type text)),
keys AS MATERIALIZED (
 SELECT edge.job_id FROM unnest($2::text[]) target(id) CROSS JOIN LATERAL (
  SELECT dt.job_id FROM pgjobdb.dependency_targets dt
  WHERE dt.tenant_id=$1 AND dt.target_kind='job' AND dt.target_id=target.id
  ORDER BY dt.job_id COLLATE "C",dt.wait_id COLLATE "C" LIMIT 64
 ) edge
 UNION
 SELECT page.job_id FROM routes r CROSS JOIN LATERAL (
  SELECT j.job_id,j.wait_for FROM pgjobdb.jobs j
  WHERE j.tenant_id=$1 AND j.route_job_type=r.job_type AND j.task_type IS NULL
    AND r.task_type='' AND NOT j.cancel_requested
  ORDER BY j.created_at LIMIT 64
 ) page WHERE page.wait_for && $2::text[]
 UNION
 SELECT page.job_id FROM routes r CROSS JOIN LATERAL (
  SELECT j.job_id,j.wait_for FROM pgjobdb.jobs j
  WHERE j.tenant_id=$1 AND j.route_job_type=r.job_type AND j.task_type=r.task_type
    AND r.task_type<>'' AND NOT j.cancel_requested
  ORDER BY j.created_at LIMIT 64
 ) page WHERE page.wait_for && $2::text[]
)
SELECT (j.entry).job_id,stamp.at FROM keys CROSS JOIN stamp
CROSS JOIN LATERAL (
 SELECT jobs AS entry FROM pgjobdb.jobs WHERE tenant_id=$1 AND job_id=keys.job_id LIMIT 1
) j
WHERE ((j.entry).wait_until_is_deadline OR (j.entry).available_at<=stamp.at)
  AND pgjobdb.job_status_at(j.entry,stamp.at)='PENDING_JOBS'
LIMIT 64`

func (capture *workHintCapture) read(ctx context.Context, tx *sql.Tx, targets []string) {
	if capture.source == nil {
		return
	}
	type selector struct {
		Job  string `json:"job_type"`
		Task string `json:"task_type"`
	}
	routes := make([]selector, 0, len(capture.routes))
	for _, route := range capture.routes {
		routes = append(routes, selector{route.JobType, route.TaskType})
	}
	encoded, err := json.Marshal(routes)
	if err != nil {
		return
	}
	if !optionalHintRead(ctx, tx, func() error {
		rows, err := tx.QueryContext(ctx, captureWorkHints, capture.tenant, pq.Array(targets), string(encoded))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id, &capture.before); err != nil {
				return err
			}
			capture.jobs = append(capture.jobs, id)
		}
		return rows.Err()
	}) {
		capture.jobs = nil
	}
}

// A deadline alone is not a settlement. Confirm that the wait actually
// closed or the array cleared, and do not hint a newly due alternate route.
const settledWorkHints = `
WITH stamp AS MATERIALIZED (SELECT pgjobdb.scheduler_now() AS at)
SELECT DISTINCT route.effective_job_type,coalesce(route.effective_task_type,'')
FROM unnest($2::text[]) key(id) CROSS JOIN stamp
CROSS JOIN LATERAL (
 SELECT jobs AS entry,tenant_id,job_id FROM pgjobdb.jobs WHERE tenant_id=$1 AND job_id=key.id LIMIT 1
) j
JOIN pgjobdb.job_facts f USING (tenant_id,job_id)
JOIN pgjobdb.cells c USING (tenant_id,cell_id)
LEFT JOIN pgjobdb.dependency_waits w ON (w.tenant_id,w.job_id,w.wait_id)=(j.tenant_id,j.job_id,(j.entry).dependency_wait_id)
CROSS JOIN LATERAL pgjobdb.effective_native_route(j.entry,stamp.at) route
CROSS JOIN LATERAL pgjobdb.effective_native_route(j.entry,$3) previous
WHERE f.hidden_at IS NULL AND c.state='ACTIVE' AND cardinality((j.entry).wait_for)=0
  AND ((j.entry).dependency_wait_id IS NULL OR w.state IN ('SATISFIED','FAILED'))
  AND (route.effective_job_type,route.effective_task_type) IS NOT DISTINCT FROM
      (previous.effective_job_type,previous.effective_task_type)
  AND route.effective_job_type IS NOT NULL AND pgjobdb.job_status_at(j.entry,stamp.at)='READY'`

func (capture workHintCapture) ready(ctx context.Context, tx *sql.Tx) []jobdb.Route {
	if len(capture.jobs) == 0 {
		return nil
	}
	var routes []jobdb.Route
	if !optionalHintRead(ctx, tx, func() error {
		rows, err := tx.QueryContext(ctx, settledWorkHints, capture.tenant, pq.Array(capture.jobs), capture.before)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var route jobdb.Route
			if err := rows.Scan(&route.JobType, &route.TaskType); err != nil {
				return err
			}
			routes = append(routes, route)
		}
		return rows.Err()
	}) {
		return nil
	}
	return routes
}

func (capture workHintCapture) publish(routes []jobdb.Route) {
	for _, route := range routes {
		capture.source.Publish(capture.tenant, route)
	}
}

// Call after pool admission, in the same tenant-before-row lock order as SQL.
// With no subscriber (or no bounded target set), keep the original SQL path.
func withSettlementHints(ctx context.Context, db DB, tenant string, targets []string, mutate func(DB) error) error {
	capture := watchSettlement(ctx, db, tenant, targets)
	if capture.source == nil {
		return mutate(db)
	}
	tx, err := db.(*sql.DB).BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT pgjobdb._goal_lock($1)`, tenant); err != nil {
		return err
	}
	capture.read(ctx, tx, targets)
	if err := mutate(tx); err != nil {
		return err
	}
	routes := capture.ready(ctx, tx)
	if err := tx.Commit(); err != nil {
		return err
	}
	capture.publish(routes)
	return nil
}

func submitWorkReady(ctx context.Context, tx *sql.Tx, tenant, id string) bool {
	var ready bool
	return optionalHintRead(ctx, tx, func() error {
		return tx.QueryRowContext(ctx, `SELECT pgjobdb.job_status_at(j,pgjobdb.scheduler_now())='READY'
		 FROM pgjobdb.jobs j WHERE j.tenant_id=$1 AND j.job_id=$2`, tenant, id).Scan(&ready)
	}) && ready
}
