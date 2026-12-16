package installer

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	pgsql "github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/projectstorage"
	"github.com/lib/pq"
)

var leaseActivityDefinitions = []string{
	"_archive_and_delete_job", "_complete_native_locked_job", "_extend_lease",
	"archive_cancelled_jobs", "claim_append", "claim_native_task", "delete_native_jobs",
	"get_native_work", "list_native_jobs", "release_append", "renew_native_lease",
}

func validateLeaseActivity(ctx context.Context, tx *sql.Tx) error {
	const format = FormatVersion
	var total, valid int
	if err := tx.QueryRowContext(ctx, `SELECT count(*), count(*) FILTER (WHERE a.atttypid='timestamptz'::regtype AND a.atttypmod=-1 AND NOT a.attnotnull AND NOT a.atthasdef AND a.attidentity='' AND a.attgenerated='')
 FROM pg_attribute a WHERE a.attrelid IN ('pgjobdb.jobs'::regclass,'pgjobdb.jobs_archive'::regclass)
   AND a.attname='last_lease_updated_at' AND NOT a.attisdropped`).Scan(&total, &valid); err != nil {
		return err
	}
	if total != 2 || valid != 2 {
		return fmt.Errorf("pgjobdb: expected nullable last_lease_updated_at on jobs and jobs_archive")
	}
	if err := projectstorage.VerifySchedulerClock(ctx, tx); err != nil {
		return err
	}
	var guarded bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.project_installation') IS NOT NULL`).Scan(&guarded); err != nil {
		return err
	}
	program := pgsql.TransactionSQL
	expected := make(map[string][]string)
	for _, definition := range projectstorage.EntryDefinition.FindAllStringSubmatch(program, -1) {
		expected[definition[1]] = definition
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.proname,p.prosrc,l.lanname,p.provolatile::text,
 p.prokind='f' AND NOT p.proisstrict AND NOT p.prosecdef AND NOT p.proleakproof AND p.proparallel='u',
 lower(coalesce(array_to_string(p.proconfig,','),''))
 FROM pg_proc p JOIN pg_language l ON l.oid=p.prolang WHERE p.pronamespace='pgjobdb'::regnamespace AND p.proname=ANY($1)`, pq.Array(leaseActivityDefinitions))
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := make(map[string]bool)
	for rows.Next() {
		var name, body, language, volatility string
		var executionAttributesValid bool
		var settings string
		if err := rows.Scan(&name, &body, &language, &volatility, &executionAttributesValid, &settings); err != nil {
			return err
		}
		definition := expected[name]
		if definition == nil {
			return fmt.Errorf("pgjobdb: unexpected lease definition %s in format %d", name, format)
		}
		header := strings.ToUpper(strings.SplitN(definition[0], "AS $$", 2)[0])
		wantLanguage, wantVolatility := "plpgsql", "v"
		if strings.Contains(header, "LANGUAGE SQL") {
			wantLanguage = "sql"
		}
		if strings.Contains(header, "STABLE") {
			wantVolatility = "s"
		}
		wantSettings := ""
		if strings.Contains(header, "SET TIMEZONE = 'UTC'") {
			wantSettings = "timezone=utc"
		}
		wantBody := definition[2]
		if guarded {
			wantBody, err = projectstorage.GuardedBody(name, wantBody)
			if err != nil {
				return err
			}
			if name == "release_append" {
				wantLanguage = "plpgsql"
			}
		}
		if seen[name] || body != wantBody || language != wantLanguage || volatility != wantVolatility || !executionAttributesValid || settings != wantSettings {
			return fmt.Errorf("pgjobdb: altered lease definition %s in format %d", name, format)
		}
		seen[name] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, name := range leaseActivityDefinitions {
		if !seen[name] {
			return fmt.Errorf("pgjobdb: missing lease definition %s in format %d", name, format)
		}
	}
	return nil
}
