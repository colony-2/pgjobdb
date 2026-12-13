package pgjobdb

import (
	_ "embed"
	"strings"
)

// SQL contains the pgjobdb schema definition for consumers who need to apply it programmatically.
//
//go:embed pgjobdb.sql
var baseSQL string

//go:embed goal_discovery.sql
var discoverySQL string

//go:embed retained_conversion.sql
var conversionSQL string

//go:embed resource_backoff.sql
var resourceSQL string

//go:embed cell_configuration.sql
var CellConfigurationSQL string

//go:embed retirement.sql
var RetirementSQL string

// TransactionSQL is the installer-owned DDL without transaction delimiters.
// Callers must validate and exclude writers before applying a historical input.
var TransactionSQL = strings.TrimSuffix(strings.TrimPrefix(baseSQL, "BEGIN;"), "\n")

const ProtectRestartSourceSQL = `CREATE TRIGGER immutable_restart_source BEFORE UPDATE OF restart_source_job_id ON pgjobdb.job_facts
 FOR EACH ROW EXECUTE FUNCTION pgjobdb._immutable_restart_source();`

var SQL string

//go:embed historical_lease_definitions.sql
var HistoricalLeaseSQL string

// UpgradeSQL applies the target definitions without seeding or advancing the marker.
var UpgradeSQL string

func init() {
	end := strings.LastIndex(TransactionSQL, "ALTER TABLE pgjobdb.installation DROP CONSTRAINT")
	start := strings.Index(TransactionSQL, "CREATE EXTENSION IF NOT EXISTS pgcrypto;")
	clock := strings.Index(TransactionSQL, "CREATE OR REPLACE FUNCTION pgjobdb.scheduler_now()")
	guard := strings.Index(TransactionSQL, "DO $$ BEGIN")
	UpgradeSQL = "SET LOCAL search_path = pgjobdb, public;\n" + TransactionSQL[clock:guard] + TransactionSQL[start:end] + conversionSQL + "\n" + discoverySQL + "\n" + resourceSQL
	finish := strings.TrimSuffix(strings.TrimSpace(TransactionSQL[end:]), "COMMIT;")
	installCellSQL := strings.Replace(CellConfigurationSQL, "CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1)
	retained := TransactionSQL[:end] + conversionSQL + "\n" + discoverySQL + "\n" + resourceSQL + "\n" + installCellSQL + "\n" + finish
	TransactionSQL = retained + "\n" + RetirementSQL + "\n" + ProtectRestartSourceSQL + `
ALTER TABLE pgjobdb.installation DROP CONSTRAINT installation_format_version_check;
UPDATE pgjobdb.installation SET format_version=18;
ALTER TABLE pgjobdb.installation ADD CONSTRAINT installation_format_version_check CHECK (format_version=18);
`
	SQL = `BEGIN;
 DO $$ BEGIN
  IF to_regclass('pgjobdb.project_installation') IS NOT NULL THEN
   RAISE EXCEPTION 'project installation exists; use the pgjobdb installer to preserve project guards';
  END IF;
 END $$;
  DO $$ BEGIN
   IF to_regnamespace('pgjobdb') IS NOT NULL OR to_regnamespace('pgwf') IS NOT NULL OR EXISTS (
     SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE c.relkind IN ('r','p','f') AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%'
   ) THEN RAISE EXCEPTION 'existing database requires explicit verification or offline migration'; END IF;
  END $$;
 ` + TransactionSQL + "\nCOMMIT;"
}
