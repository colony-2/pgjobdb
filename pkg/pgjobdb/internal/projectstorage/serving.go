package projectstorage

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lib/pq"
)

func ValidateServingLogin(ctx context.Context, query Queryer, role string) error {
	var valid bool
	err := query.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT FROM pg_roles WHERE rolname=$1 AND rolname<>current_user AND rolname<>session_user
   AND rolcanlogin AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
   AND has_database_privilege(oid,current_database(),'CONNECT')
 )`, role).Scan(&valid)
	if err != nil {
		return fmt.Errorf("verify runtime login: %w", err)
	}
	if !valid {
		return fmt.Errorf("--runtime-role must name an existing restricted login with CONNECT, separate from the operator")
	}
	return nil
}

func ProvisionFreshServingLogin(ctx context.Context, tx *sql.Tx, role string) error {
	serving := pq.QuoteIdentifier(role)
	_, err := tx.ExecContext(ctx, `
GRANT USAGE ON SCHEMA pgjobdb, public TO `+serving+`;
GRANT CREATE ON SCHEMA public TO `+serving+`;
GRANT SELECT ON pgjobdb.installation, pgjobdb.project_installation, pgjobdb.jobs_with_status, pgjobdb.native_jobs TO `+serving+`;
GRANT UPDATE (job_id) ON pgjobdb.jobs_with_status TO `+serving+`;
GRANT SELECT, UPDATE ON public.jobdb_project_catalog TO `+serving+`;
GRANT SELECT, INSERT, UPDATE, DELETE ON public.jobdb_configuration,
 pgjobdb.cell_catalog, pgjobdb.cells, pgjobdb.cell_names, pgjobdb.cell_requests, pgjobdb.cell_configuration,
 pgjobdb.job_preparations, pgjobdb.dependency_waits, pgjobdb.dependency_targets,
 pgjobdb.resource_configuration, pgjobdb.resource_receipts, pgjobdb.resource_sequences,
 pgjobdb.jobs, pgjobdb.jobs_archive, pgjobdb.jobs_trace, pgjobdb.lease_events,
 pgjobdb.job_facts, pgjobdb.job_client_state TO `+serving+`;
GRANT USAGE, SELECT ON SEQUENCE pgjobdb.jobs_trace_id_seq, pgjobdb.lease_events_event_id_seq TO `+serving+`;
GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA pgjobdb TO `+serving+`;
ALTER TABLE public.jobdb_chapter_stories OWNER TO `+serving+`;
ALTER TABLE public.jobdb_chapter_chapters OWNER TO `+serving+`;
ALTER TABLE public.jobdb_chapter_artifacts OWNER TO `+serving+`;
ALTER TABLE public.jobdb_schemas OWNER TO `+serving)
	if err != nil {
		return fmt.Errorf("provision fresh runtime login: %w", err)
	}
	return nil
}
