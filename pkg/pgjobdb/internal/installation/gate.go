package installation

import (
	"context"
	"database/sql"
	"fmt"
)

const FormatVersion = 18

const LockSQL = `SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended('pgjobdb.installation',0))`

const markerExists = `SELECT pg_catalog.to_regclass('pgjobdb.installation') IS NOT NULL`

const markerShape = `SELECT c.relkind='r' AND c.relpersistence='p' AND NOT c.relispartition
 AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity
 AND NOT EXISTS (SELECT FROM pg_catalog.pg_inherits WHERE inhrelid=c.oid OR inhparent=c.oid)
 AND (SELECT count(*)=3 AND bool_and(attnotnull AND NOT attisdropped AND attidentity='' AND attgenerated='' AND atttypmod=-1 AND (
    (attnum=1 AND attname='name' AND atttypid='pg_catalog.text'::pg_catalog.regtype AND NOT atthasdef) OR
    (attnum=2 AND attname='format_version' AND atttypid='pg_catalog.int4'::pg_catalog.regtype AND NOT atthasdef) OR
    (attnum=3 AND attname='installed_at' AND atttypid='pg_catalog.timestamptz'::pg_catalog.regtype AND atthasdef)))
    FROM pg_catalog.pg_attribute WHERE attrelid=c.oid AND attnum>0)
 FROM pg_catalog.pg_class c WHERE c.oid=pg_catalog.to_regclass('pgjobdb.installation')`

const markerCurrent = `SELECT count(*)=1 AND COALESCE(bool_and(name COLLATE pg_catalog."C"='pgjobdb' AND format_version=18 AND installed_at IS NOT NULL), false)
 FROM ONLY pgjobdb.installation`

const markerProtected = `SELECT count(*)=3
 AND count(*) FILTER (WHERE contype='p' AND conkey=ARRAY[1]::smallint[]
  AND EXISTS (SELECT FROM pg_catalog.pg_index WHERE indexrelid=conindid AND indisvalid AND indisready))=1
 AND count(*) FILTER (WHERE contype='c' AND NOT connoinherit AND (
  (conname='installation_name_check' AND pg_catalog.pg_get_constraintdef(oid)='CHECK ((name = ''pgjobdb''::text))') OR
  (conname='installation_format_version_check' AND pg_catalog.pg_get_constraintdef(oid)='CHECK ((format_version = 18))')))=2
 AND bool_and(convalidated AND NOT condeferrable)
 FROM pg_catalog.pg_constraint WHERE conrelid='pgjobdb.installation'::pg_catalog.regclass AND contype IN ('c','p')`

// PostgreSQL reserves OIDs below FirstNormalObjectId (16384) for system objects.
// Inspect the object catalogs directly: dependencies on pinned objects are not
// recorded, so e.g. a cast between built-in types can have no pg_depend rows.
const positivelyEmpty = `SELECT NOT (
 EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE oid>=16384 OR nspname NOT IN ('public','pg_catalog','information_schema','pg_toast')) OR
 EXISTS (SELECT FROM pg_catalog.pg_class WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_proc WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_type WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_am WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_cast WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_collation WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_conversion WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_default_acl WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_extension WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_language WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_opclass WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_operator WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_opfamily WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_transform WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_ts_config WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_ts_dict WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_ts_parser WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_ts_template WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_statistic_ext WHERE oid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_depend WHERE objid>=16384) OR
 EXISTS (SELECT FROM pg_catalog.pg_largeobject_metadata) OR
 EXISTS (SELECT FROM pg_catalog.pg_foreign_data_wrapper) OR
 EXISTS (SELECT FROM pg_catalog.pg_event_trigger) OR
 EXISTS (SELECT FROM pg_catalog.pg_publication) OR
 EXISTS (SELECT FROM pg_catalog.pg_subscription
  WHERE subdbid=(SELECT oid FROM pg_catalog.pg_database WHERE datname=pg_catalog.current_database())))`

const (
	unsupported = "pgjobdb: unsupported installation; format 18 is required"
	malformed   = "pgjobdb: damaged installation marker; format 18 is required"
	occupied    = "pgjobdb: occupied storage without an installation marker; format 18 is required"
	already     = "pgjobdb: fresh initialization requires empty storage; format 18 is already installed"
)

// FreshGuardSQL is the raw bootstrap's gate, run after acquiring LockSQL.
const FreshGuardSQL = `DO $pgjobdb_install$
BEGIN
 IF (` + markerExists + `) THEN
  IF NOT COALESCE((` + markerShape + `), false) THEN RAISE EXCEPTION '` + malformed + `'; END IF;
  IF NOT (` + markerCurrent + `) THEN RAISE EXCEPTION '` + unsupported + `'; END IF;
  IF NOT (` + markerProtected + `) THEN RAISE EXCEPTION '` + malformed + `'; END IF;
  RAISE EXCEPTION '` + already + `';
 END IF;
 IF NOT (` + positivelyEmpty + `) THEN RAISE EXCEPTION '` + occupied + `'; END IF;
END $pgjobdb_install$;
`

// Inspect returns fresh only after establishing an empty catalog. It never
// returns or dispatches on unsupported marker values.
func Inspect(ctx context.Context, tx *sql.Tx) (fresh bool, err error) {
	var exists bool
	if err = tx.QueryRowContext(ctx, markerExists).Scan(&exists); err != nil {
		return false, fmt.Errorf("pgjobdb: inspect installation marker: %w", err)
	}
	if exists {
		for _, check := range []struct{ query, diagnostic string }{
			{markerShape, malformed}, {markerCurrent, unsupported}, {markerProtected, malformed},
		} {
			var valid bool
			if err = tx.QueryRowContext(ctx, check.query).Scan(&valid); err != nil {
				return false, fmt.Errorf("pgjobdb: inspect installation marker: %w", err)
			}
			if !valid {
				return false, fmt.Errorf("%s", check.diagnostic)
			}
		}
		return false, nil
	}
	var empty bool
	if err = tx.QueryRowContext(ctx, positivelyEmpty).Scan(&empty); err != nil {
		return false, fmt.Errorf("pgjobdb: cannot establish empty storage: %w", err)
	}
	if !empty {
		return false, fmt.Errorf("%s", occupied)
	}
	return true, nil
}

func RequireFresh(ctx context.Context, tx *sql.Tx) error {
	fresh, err := Inspect(ctx, tx)
	if err != nil {
		return err
	}
	if !fresh {
		return fmt.Errorf("%s", already)
	}
	return nil
}
