package installer

import (
	"context"
	"database/sql"
	"fmt"
)

func validateCellConfiguration(ctx context.Context, tx *sql.Tx, version int) error {
	var exists, certificate bool
	if err := tx.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.cell_configuration') IS NOT NULL,
 to_regclass('pgjobdb.project_cell_configuration_upgrade') IS NOT NULL`).Scan(&exists, &certificate); err != nil {
		return err
	}
	if version < retainedFormat {
		if exists || certificate {
			return fmt.Errorf("pgjobdb: unexpected cell configuration definitions in format %d", version)
		}
		return nil
	}
	if !exists {
		return fmt.Errorf("pgjobdb: missing cell configuration storage")
	}
	var valid bool
	err := tx.QueryRowContext(ctx, `SELECT
 (SELECT relkind='r' AND NOT relispartition AND relpersistence='p' AND NOT relrowsecurity
   FROM pg_class WHERE oid='pgjobdb.cell_configuration'::regclass)
 AND (SELECT count(*)=3 AND bool_and(NOT attisdropped AND attnotnull AND NOT atthasdef AND attidentity='' AND attgenerated='' AND atttypmod=-1 AND (
   (attnum=1 AND attname='tenant_id' AND atttypid='text'::regtype AND attcollation='default'::regcollation) OR
   (attnum=2 AND attname='cell_id' AND atttypid='text'::regtype AND attcollation='default'::regcollation) OR
   (attnum=3 AND attname='snapshot' AND atttypid='bytea'::regtype)))
   FROM pg_attribute WHERE attrelid='pgjobdb.cell_configuration'::regclass AND attnum>0)
 AND (SELECT count(*)=2 AND count(*) FILTER (WHERE contype='p' AND conkey=ARRAY[1,2]::smallint[]
    AND EXISTS (SELECT 1 FROM pg_index WHERE indexrelid=conindid AND indisvalid AND indisready))=1
   AND count(*) FILTER (WHERE contype='f' AND conkey=ARRAY[1,2]::smallint[] AND confkey=ARRAY[1,2]::smallint[]
    AND confrelid='pgjobdb.cells'::regclass AND confupdtype='a' AND confdeltype='a' AND confmatchtype='s')=1
   AND bool_and(convalidated AND NOT condeferrable) FROM pg_constraint WHERE conrelid='pgjobdb.cell_configuration'::regclass)`).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("pgjobdb: invalid cell configuration storage definitions")
	}
	return nil
}
