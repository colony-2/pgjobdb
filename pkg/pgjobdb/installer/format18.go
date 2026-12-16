package installer

import (
	"context"
	"database/sql"
	"fmt"

	pgsql "github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/projectstorage"
)

func validateFormat18(ctx context.Context, tx *sql.Tx) error {
	if err := validateScheduler(ctx, tx); err != nil {
		return err
	}
	var valid bool
	err := tx.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.retained_goal_projection') IS NULL
 AND NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace='pgjobdb'::regnamespace
  AND proname IN ('goal_info','fail_goal','_resolve_goal','_goal_members','_validate_selected_goal'))
 AND EXISTS (SELECT FROM pg_attribute WHERE attrelid='pgjobdb.job_facts'::regclass
  AND attname='restart_source_job_id' AND atttypid='text'::regtype AND NOT attnotnull AND NOT attisdropped)
 AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='pgjobdb.dependency_targets'::regclass
  AND conname='exact_dependency_target' AND convalidated)
 AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid='pgjobdb.job_facts'::regclass
  AND tgname='immutable_restart_source' AND tgfoid=to_regprocedure('pgjobdb._immutable_restart_source()') AND tgenabled='O')`).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("pgjobdb: incomplete format 18 job definitions")
	}
	return verifyProjects(ctx, tx)
}

var requiredFunctions = []string{
	"prepare_job", "dependency_wait_info",
	"submit_native_job", "get_native_work", "delete_native_jobs",
	"job_status_at", "effective_native_route",
	"complete_native_job", "complete_native_unheld_job",
	"validate_native_lease", "renew_native_lease", "cancel_native_job",
	"reschedule_native_job",
	"claim_native_task", "claim_append", "release_append",
	"get_native_job", "get_native_job_status",
	"list_native_jobs",
	"_goal_lock", "_register_wait", "_evaluate_wait", "_settle_target", "_check_goal_cycle", "_archive_goal_identity", "_terminal_goals",
}

func validateScheduler(ctx context.Context, tx *sql.Tx) error {
	const version = FormatVersion
	if err := validateCellConfiguration(ctx, tx); err != nil {
		return err
	}
	for _, table := range []string{"cells", "cell_catalog", "cell_names", "cell_requests", "jobs", "jobs_archive", "jobs_trace", "job_facts", "job_client_state", "job_preparations", "dependency_waits", "dependency_targets", "lease_events"} {
		var exists bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_catalog.pg_class WHERE oid=pg_catalog.to_regclass($1) AND relkind='r' AND relpersistence='p' AND NOT relispartition AND NOT relrowsecurity)`, "pgjobdb."+table).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("pgjobdb: incomplete format 18: missing or invalid table %s", table)
		}
	}
	if err := validateProtections(ctx, tx); err != nil {
		return err
	}
	checks := []string{
		`SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f LEFT JOIN pgjobdb.cells c USING(tenant_id,cell_id) WHERE c.cell_id IS NULL OR f.goal_id='')`,
		`SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f LEFT JOIN pgjobdb.jobs j USING(tenant_id,job_id) LEFT JOIN pgjobdb.jobs_archive a USING(tenant_id,job_id) LEFT JOIN pgjobdb.job_client_state s USING(tenant_id,job_id) WHERE (j.job_id IS NULL)=(a.job_id IS NULL) OR COALESCE(j.goal_id,a.goal_id) IS DISTINCT FROM f.goal_id OR s.job_id IS NULL)`,
		`SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.job_preparations p LEFT JOIN pgjobdb.cells c USING(tenant_id,cell_id) WHERE c.cell_id IS NULL)`,
		`SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.jobs j LEFT JOIN pgjobdb.job_facts f USING(tenant_id,job_id) WHERE f.job_id IS NULL)`,
		`SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.jobs_archive a LEFT JOIN pgjobdb.job_facts f USING(tenant_id,job_id) WHERE f.job_id IS NULL)`,
		`SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.dependency_waits w LEFT JOIN pgjobdb.job_facts f USING(tenant_id,job_id) WHERE f.job_id IS NULL)`,
	}
	checks = append(checks, `SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f WHERE f.goal_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts o WHERE o.tenant_id=f.tenant_id AND o.goal_id=f.goal_id AND o.goal_origin))`)
	for _, query := range checks {
		var valid bool
		if err := tx.QueryRowContext(ctx, query).Scan(&valid); err != nil {
			return fmt.Errorf("pgjobdb: inspect format %d: %w", version, err)
		}
		if !valid {
			return fmt.Errorf("pgjobdb: corrupt retained references in format %d", version)
		}
	}
	var countValidPlaceholder bool
	if err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.jobs WHERE consecutive_expirations<0 UNION ALL SELECT 1 FROM pgjobdb.jobs_archive WHERE consecutive_expirations<0)`).Scan(&countValidPlaceholder); err != nil {
		return err
	}
	if !countValidPlaceholder {
		return fmt.Errorf("pgjobdb: negative crash count")
	}
	var defaultValid bool
	if err := tx.QueryRowContext(ctx, `SELECT count(*)=1 AND COALESCE(bool_and(singleton AND protocol_version=1 AND crash_allowance>0),FALSE) FROM pgjobdb.resource_configuration`).Scan(&defaultValid); err != nil {
		return err
	}
	if !defaultValid {
		return fmt.Errorf("pgjobdb: invalid installed crash default")
	}
	if err := pgsql.VerifyResourceBackoff(ctx, tx); err != nil {
		return err
	}
	columns := map[string][]string{
		"dependency_waits": {"deadline_exact"},
		"job_preparations": {"selected_goal_id", "receipt"},
		"job_facts":        {"append_key", "append_gen", "hidden_at", "goal_id", "cell_id", "cell_repo", "cell_name", "goal_origin", "goal_created_at", "goal_closed_at", "goal_success_job_id", "historical_goal_success", "record_kind", "terminal_failure", "restart_source_job_id"},
		"job_client_state": {"client_payload", "revision", "initial_payload_digest"},
		"jobs":             {"goal_id", "dependency_wait_id", "route_job_type", "work_kind", "lease_worker_id", "lease_route_job_type", "lease_work_kind", "lease_task_type", "alternate_at", "wait_until_is_deadline"},
		"jobs_archive":     {"final_route_job_type", "final_work_kind", "final_alternate_at"},
	}
	columns["job_facts"] = append(columns["job_facts"], "initial_dependencies")

	var archiveColumn, validArchiveColumn bool
	if err := tx.QueryRowContext(ctx, `SELECT count(*)=1, count(*) FILTER (WHERE atttypid='bigint'::regtype AND NOT attnotnull AND NOT atthasdef AND attidentity='' AND attgenerated='')=1
 FROM pg_attribute WHERE attrelid='pgjobdb.cells'::regclass AND attname='archived_at_ns' AND NOT attisdropped`).Scan(&archiveColumn, &validArchiveColumn); err != nil {
		return err
	}
	if !archiveColumn || !validArchiveColumn {
		return fmt.Errorf("pgjobdb: invalid cell archive marker in format %d", version)
	}
	if err := validateLeaseActivity(ctx, tx); err != nil {
		return err
	}
	for table, names := range columns {
		for _, column := range names {
			var exists bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='pgjobdb' AND table_name=$1 AND column_name=$2)`, table, column).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return fmt.Errorf("pgjobdb: incomplete format %d: missing %s.%s", version, table, column)
			}
		}
	}

	for _, name := range requiredFunctions {
		var found bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_catalog.pg_proc p WHERE p.pronamespace='pgjobdb'::pg_catalog.regnamespace AND p.proname=$1 AND p.prosrc<>'')`, name).Scan(&found); err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("pgjobdb: incomplete format %d: missing definition %s", version, name)
		}
	}
	return validateTargetContract(ctx, tx)
}

func validateTargetContract(ctx context.Context, tx *sql.Tx) error {
	var retired bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.goals') IS NOT NULL OR to_regclass('pgjobdb.goal_candidates') IS NOT NULL OR EXISTS(SELECT 1 FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='pgjobdb' AND (p.proname='add_goal_candidate' OR (p.proname<>'_goal_lock' AND p.prosrc ~ 'pgjobdb[.](goals|goal_candidates)\M')) )`).Scan(&retired); err != nil {
		return err
	}
	if retired {
		return fmt.Errorf("pgjobdb: removed lifecycle object remains")
	}
	var references bool
	if err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f JOIN pgjobdb.job_facts o ON o.tenant_id=f.tenant_id AND o.goal_id=f.goal_id AND o.goal_origin LEFT JOIN pgjobdb.jobs_archive winner ON winner.tenant_id=f.tenant_id AND winner.job_id=f.goal_success_job_id WHERE f.cell_id<>o.cell_id OR f.cell_repo<>o.cell_repo OR (f.goal_success_job_id IS NOT NULL AND (winner.job_id IS NULL OR winner.completion_status<>'success' OR (f.historical_goal_success AND NOT f.goal_origin) OR (NOT f.historical_goal_success AND f.goal_success_job_id<>f.job_id))))`).Scan(&references); err != nil {
		return err
	}
	if !references {
		return fmt.Errorf("pgjobdb: inconsistent retained owner or closure witness")
	}
	var valid bool
	if err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM pgjobdb.job_facts f LEFT JOIN pgjobdb.jobs j USING(tenant_id,job_id) LEFT JOIN pgjobdb.jobs_archive a USING(tenant_id,job_id) WHERE f.record_kind<>'EXECUTION' AND (j.job_id IS NOT NULL OR a.job_id IS NULL OR a.completion_status IS DISTINCT FROM 'failed' OR a.archived_at IS DISTINCT FROM f.goal_closed_at OR a.created_at IS DISTINCT FROM f.created_at OR a.completion_detail IS DISTINCT FROM f.terminal_failure->>'message' OR a.lease_id IS NOT NULL OR a.final_route_job_type IS NOT NULL OR a.payload<>'{}'::jsonb OR a.metadata<>'{}'::jsonb))`).Scan(&valid); err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("pgjobdb: inconsistent protected archive mirror")
	}

	return nil
}

func verifyProjects(ctx context.Context, tx *sql.Tx) error {
	var exists bool
	err := tx.QueryRowContext(ctx, `SELECT to_regclass('public.jobdb_project_catalog') IS NOT NULL
 OR to_regclass('pgjobdb.project_installation') IS NOT NULL
 OR to_regnamespace('pgjobdb_supersession') IS NOT NULL
 OR to_regclass('pgjobdb.project_goal_retirement_upgrade') IS NOT NULL
 OR to_regclass('pgjobdb.project_scheduler_upgrade') IS NOT NULL
 OR to_regclass('pgjobdb.project_cell_configuration_upgrade') IS NOT NULL
 OR EXISTS(SELECT 1 FROM pg_proc WHERE pronamespace=to_regnamespace('pgjobdb') AND proname IN ('_project_write_check','_project_row_guard','_project_no_truncate'))
 OR EXISTS(SELECT 1 FROM pg_trigger t JOIN pg_class c ON c.oid=t.tgrelid JOIN pg_namespace n ON n.oid=c.relnamespace WHERE t.tgname IN ('project_admission_row','project_admission_truncate') AND (n.nspname='pgjobdb' OR n.nspname='public' AND c.relname LIKE 'jobdb_%'))`).Scan(&exists)
	if err != nil || !exists {
		return err
	}
	if err := projectstorage.Verify(ctx, tx); err != nil {
		return err
	}
	_, err = projectstorage.VerifySupersession(ctx, tx)
	return err
}
