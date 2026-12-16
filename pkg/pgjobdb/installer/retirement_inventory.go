package installer

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
)

type RetirementInventory struct {
	SourceFormat int               `json:"sourceFormat"`
	DatabaseOID  int64             `json:"databaseOid"`
	Complete     bool              `json:"complete"`
	Checks       []string          `json:"checks"`
	Blockers     []json.RawMessage `json:"blockers"`
}

func (inventory RetirementInventory) Clear() bool {
	return inventory.Complete && len(inventory.Blockers) == 0
}

func (installer Installer) CheckGoalRetirement(ctx context.Context) (RetirementInventory, error) {
	tx, err := installer.begin(ctx, true)
	if err != nil {
		return RetirementInventory{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ`); err != nil {
		return RetirementInventory{}, err
	}
	return checkGoalRetirement(ctx, tx)
}

func checkGoalRetirement(ctx context.Context, tx *sql.Tx) (inventory RetirementInventory, err error) {
	inventory.Blockers = []json.RawMessage{}
	inventory.Checks = []string{}
	if _, err = tx.ExecContext(ctx, `SET LOCAL row_security = off`); err != nil {
		return
	}
	if err = tx.QueryRowContext(ctx, `SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()`).Scan(&inventory.DatabaseOID); err != nil {
		return
	}
	if inventory.SourceFormat, err = inspectInstallation(ctx, tx); err != nil {
		return
	}
	version := inventory.SourceFormat
	if version < 9 || version > 17 {
		return inventory, fmt.Errorf("pgjobdb: no goal retirement inventory profile for format %d", version)
	}
	if err = validateInput(ctx, tx, version); err != nil {
		return
	}
	if _, err = inspectProjects(ctx, tx); err != nil {
		return
	}
	inventory.Checks = append(inventory.Checks, "source_schema_and_guards")
	read := func(check, query string) error {
		blockers, queryErr := reportRows(ctx, tx, query)
		if queryErr != nil {
			return fmt.Errorf("pgjobdb: incomplete goal retirement inventory (%s): %w", check, queryErr)
		}
		inventory.Blockers = append(inventory.Blockers, blockers...)
		inventory.Checks = append(inventory.Checks, check)
		return nil
	}
	if err = read("waits", retirementWaitsSQL); err != nil {
		return
	}
	if err = read("wait_index_and_owners", retirementWaitReferencesSQL); err != nil {
		return
	}
	if err = read("job_preparations", retirementPreparationsSQL(version)); err != nil {
		return
	}
	var scheduleKind string
	var scheduleColumns int
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT relkind::text FROM pg_class WHERE oid=to_regclass('pgjobdb.schedules')),''),
	 (SELECT count(*) FROM pg_attribute WHERE attrelid='pgjobdb.job_facts'::regclass AND attnum>0 AND NOT attisdropped
	 AND attname IN ('schedule_id','schedule_generation','schedule_spec_hash','scheduled_at','schedule_run_id'))`).Scan(&scheduleKind, &scheduleColumns); err != nil {
		return
	}
	switch {
	case scheduleKind == "" && version >= 12 && scheduleColumns == 0:
		inventory.Checks = append(inventory.Checks, "schedules_absent")
	case scheduleKind == "r" && scheduleColumns == 5:
		if err = read("schedules", retirementScheduleSQL); err != nil {
			return
		}
		if err = read("schedule_runs", retirementScheduleRunsSQL); err != nil {
			return
		}
	default:
		return inventory, fmt.Errorf("pgjobdb: incomplete goal retirement inventory: unexpected format %d schedule storage", version)
	}
	inventory.Complete = true
	return
}

const retirementWaitsSQL = `
SELECT jsonb_build_object('category',category,'tenantId',w.tenant_id,'jobId',w.job_id,'waitId',w.wait_id) FROM pgjobdb.dependency_waits w
CROSS JOIN LATERAL (VALUES
 ('legacy_wait',w.state='PENDING' AND (
   EXISTS(SELECT FROM jsonb_array_elements(w.descriptor) d WHERE d#>'{target,goalId}' IS NOT NULL)
   OR EXISTS(SELECT FROM jsonb_array_elements(w.outcome->'dependencies') d WHERE d#>'{target,goalId}' IS NOT NULL))),
 ('invalid_wait',jsonb_typeof(w.descriptor) IS DISTINCT FROM 'array'
   OR jsonb_typeof(w.outcome->'dependencies') IS DISTINCT FROM 'array'
   OR w.outcome->>'state' IS DISTINCT FROM w.state
   OR w.outcome->>'waitId' IS DISTINCT FROM w.wait_id
   OR w.outcome#>>'{jobKey,jobId}' IS DISTINCT FROM w.job_id
   OR w.outcome#>>'{jobKey,tenantId}' IS DISTINCT FROM w.tenant_id
   OR (w.outcome->>'deadline')::timestamptz IS DISTINCT FROM w.deadline
   OR w.state NOT IN ('PENDING','SATISFIED','FAILED','TIMED_OUT','CANCELLED')),
 ('invalid_wait_dependencies', EXISTS (
   SELECT FROM jsonb_array_elements(w.descriptor) WITH ORDINALITY AS intended(edge,position)
   FULL JOIN jsonb_array_elements(w.outcome->'dependencies') WITH ORDINALITY AS recorded(edge,position) USING(position)
   WHERE intended.position IS NULL OR recorded.position IS NULL
      OR jsonb_strip_nulls(intended.edge->'target') IS DISTINCT FROM recorded.edge->'target'
      OR intended.edge->'condition' IS DISTINCT FROM recorded.edge->'condition')),
 ('invalid_wait_edge', EXISTS (
   SELECT FROM jsonb_array_elements(w.descriptor || (w.outcome->'dependencies')) d
   WHERE jsonb_typeof(d->'target') IS DISTINCT FROM 'object'
     OR (nullif(d#>>'{target,goalId}','') IS NULL) = (nullif(d#>>'{target,jobId}','') IS NULL)
     OR coalesce(d->>'condition','') NOT IN ('success','complete')))
) AS problems(category,blocked) WHERE blocked
ORDER BY w.tenant_id COLLATE "C",w.job_id COLLATE "C",w.wait_id COLLATE "C",category`

const retirementWaitReferencesSQL = `
WITH pending_edges AS (
 SELECT w.tenant_id,w.job_id,w.wait_id,
    CASE WHEN d#>>'{target,goalId}' IS NOT NULL THEN 'goal' ELSE 'job' END target_kind,
    coalesce(d#>>'{target,goalId}',d#>>'{target,jobId}') target_id
 FROM pgjobdb.dependency_waits w CROSS JOIN LATERAL jsonb_array_elements(w.outcome->'dependencies') d
 WHERE w.state='PENDING' AND d->>'state'='PENDING'
), indexed AS (
 SELECT tenant_id,job_id,wait_id,target_kind,target_id FROM pgjobdb.dependency_targets
), problems AS (
 SELECT 'invalid_wait_index' category, x.tenant_id,x.job_id,x.wait_id FROM (
   (TABLE pending_edges EXCEPT ALL TABLE indexed) UNION ALL
   (TABLE indexed EXCEPT ALL TABLE pending_edges)
 ) x
 UNION ALL
 SELECT 'invalid_pending_wait',w.tenant_id,w.job_id,w.wait_id FROM pgjobdb.dependency_waits w
 WHERE w.state='PENDING' AND (
   NOT EXISTS(SELECT FROM jsonb_array_elements(w.outcome->'dependencies') d WHERE d->>'state'='PENDING')
   OR EXISTS(SELECT FROM jsonb_array_elements(w.outcome->'dependencies') d
     WHERE d->>'state' IS DISTINCT FROM 'PENDING' AND (
       d->>'state' IS DISTINCT FROM 'SATISFIED' OR (
         d#>>'{target,jobId}' IS NOT NULL AND NOT EXISTS(
           SELECT FROM pgjobdb.jobs_archive a
           WHERE a.tenant_id=w.tenant_id AND a.job_id=d#>>'{target,jobId}'
             AND a.job_id=d->>'satisfiedByJobId'
             AND (a.completion_status='success' OR d->>'condition'='complete'))))))
 UNION ALL
 SELECT 'missing_exact_target',e.tenant_id,e.job_id,e.wait_id FROM pending_edges e
 LEFT JOIN pgjobdb.job_facts f ON f.tenant_id=e.tenant_id AND f.job_id=e.target_id
 WHERE e.target_kind='job' AND f.job_id IS NULL
 UNION ALL
 SELECT 'invalid_wait_pointer',j.tenant_id,j.job_id,j.dependency_wait_id
 FROM pgjobdb.jobs j LEFT JOIN pgjobdb.dependency_waits w
 ON w.tenant_id=j.tenant_id AND w.job_id=j.job_id AND w.wait_id=j.dependency_wait_id
 WHERE j.dependency_wait_id IS NOT NULL AND w.wait_id IS NULL
 UNION ALL
 SELECT 'invalid_submission_wait',j.tenant_id,j.job_id,'submission'
 FROM pgjobdb.jobs j JOIN pgjobdb.job_facts f USING(tenant_id,job_id)
 LEFT JOIN pgjobdb.dependency_waits w ON w.tenant_id=j.tenant_id AND w.job_id=j.job_id AND w.wait_id='submission'
 WHERE jsonb_typeof(f.initial_dependencies) IS DISTINCT FROM 'array'
 OR (f.initial_dependencies <> '[]'::jsonb AND f.initial_dependencies IS DISTINCT FROM w.descriptor)
 OR (w.state='PENDING' AND j.dependency_wait_id IS DISTINCT FROM w.wait_id)
)
SELECT jsonb_build_object('category',category,'tenantId',tenant_id,'jobId',job_id,'waitId',wait_id)
FROM problems ORDER BY tenant_id COLLATE "C",job_id COLLATE "C",wait_id COLLATE "C",category`

func retirementPreparationsSQL(version int) string {
	receiptCheck := "FALSE"
	if version >= 11 {
		receiptCheck = `(p.selected_goal_id IS NOT NULL AND p.receipt IS NULL)
		 OR (p.receipt IS NOT NULL AND (jsonb_typeof(p.receipt) IS DISTINCT FROM 'object'
		 OR NOT (
		   (NOT (p.receipt ? 'JobKey' OR p.receipt ? 'CellID')
		    AND p.receipt#>'{jobKey,jobId}' IS NOT DISTINCT FROM to_jsonb(p.job_id)
		    AND p.receipt#>'{jobKey,tenantId}' IS NOT DISTINCT FROM to_jsonb(p.tenant_id)
		    AND p.receipt->'cellId' IS NOT DISTINCT FROM to_jsonb(p.cell_id))
		   OR
		   (NOT (p.receipt ? 'jobKey' OR p.receipt ? 'cellId')
		    AND p.receipt#>'{JobKey,jobId}' IS NOT DISTINCT FROM to_jsonb(p.job_id)
		    AND p.receipt#>'{JobKey,tenantId}' IS NOT DISTINCT FROM to_jsonb(p.tenant_id)
		    AND p.receipt->'CellID' IS NOT DISTINCT FROM to_jsonb(p.cell_id))
		 )))`
	}
	return `SELECT jsonb_build_object('category',CASE WHEN NOT p.published THEN 'unpublished_preparation' ELSE 'invalid_publication' END,
	 'tenantId',p.tenant_id,'jobId',p.job_id,'requestId',p.request_id,'priorJobId',p.prior_job_id)
	 FROM pgjobdb.job_preparations p LEFT JOIN pgjobdb.job_facts f USING(tenant_id,job_id)
	 WHERE NOT p.published OR f.job_id IS NULL OR p.prior_job_id=p.job_id
	 OR p.cell_id IS DISTINCT FROM f.cell_id OR p.cell_repo IS DISTINCT FROM f.cell_repo
	 OR nullif(p.parent_job_id,'') IS DISTINCT FROM nullif(f.parent_job_id,'')
	 OR jsonb_typeof(p.dependencies) IS DISTINCT FROM 'array' OR btrim(p.descriptor)=''
	 OR ` + receiptCheck + ` ORDER BY p.tenant_id COLLATE "C",p.job_id COLLATE "C"`
}

const retirementScheduleSQL = `
SELECT jsonb_build_object('category','legacy_schedule','tenantId',s.tenant_id,'scheduleId',s.schedule_id,
 'generation',s.generation,'state',s.state,'nextJobId',s.next_job_id,'nextFireAt',s.next_fire_at)
FROM pgjobdb.schedules s LEFT JOIN pgjobdb.cells c USING(tenant_id,cell_id)
WHERE s.state IS DISTINCT FROM 'ARCHIVED' OR s.next_job_id IS NOT NULL OR s.next_fire_at IS NOT NULL
 OR s.generation<=0 OR c.cell_id IS NULL
ORDER BY s.tenant_id COLLATE "C",s.schedule_id COLLATE "C"`

const retirementScheduleRunsSQL = `
SELECT jsonb_build_object('category','invalid_schedule_run','tenantId',f.tenant_id,'jobId',f.job_id,
 'scheduleId',f.schedule_id,'generation',f.schedule_generation)
FROM pgjobdb.job_facts f LEFT JOIN pgjobdb.schedules s USING(tenant_id,schedule_id)
WHERE (f.schedule_id IS NULL) <> (f.schedule_generation IS NULL AND f.schedule_spec_hash IS NULL
 AND f.scheduled_at IS NULL AND f.schedule_run_id IS NULL)
 OR (f.schedule_id IS NOT NULL AND (s.schedule_id IS NULL OR s.cell_id<>f.cell_id
 OR f.schedule_generation IS NULL OR f.schedule_generation<=0 OR f.schedule_generation>s.generation
 OR nullif(f.schedule_spec_hash,'') IS NULL OR f.scheduled_at IS NULL OR nullif(f.schedule_run_id,'') IS NULL))
ORDER BY f.tenant_id COLLATE "C",f.job_id COLLATE "C"`
