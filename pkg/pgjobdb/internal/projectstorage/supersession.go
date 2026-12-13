package projectstorage

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/lib/pq"
)

const supersessionDDL = `
CREATE SCHEMA pgjobdb_supersession;
CREATE TABLE pgjobdb_supersession.installation (
 singleton integer PRIMARY KEY CHECK (singleton=1),
 binding text NOT NULL,
 contract text NOT NULL
);
CREATE TABLE pgjobdb_supersession.handoffs (
 tenant_id text NOT NULL,
 successor_id text NOT NULL,
 predecessor_id text NOT NULL CHECK (predecessor_id<>successor_id),
 principal text NOT NULL CHECK (principal<>''),
 outcome text NOT NULL DEFAULT '' CHECK (outcome IN ('','cancelled','already_finished')),
 PRIMARY KEY (tenant_id,successor_id),
 FOREIGN KEY (tenant_id,successor_id) REFERENCES pgjobdb.job_facts (tenant_id,job_id),
 FOREIGN KEY (tenant_id,predecessor_id) REFERENCES pgjobdb.job_facts (tenant_id,job_id)
);
CREATE TABLE pgjobdb_supersession.links (
 tenant_id text NOT NULL,
 predecessor_id text NOT NULL,
 successor_id text NOT NULL CHECK (successor_id<>predecessor_id),
 PRIMARY KEY (tenant_id,predecessor_id),
 FOREIGN KEY (tenant_id,predecessor_id) REFERENCES pgjobdb.job_facts (tenant_id,job_id),
 FOREIGN KEY (tenant_id,successor_id) REFERENCES pgjobdb.job_facts (tenant_id,job_id)
);
CREATE TRIGGER project_admission_row BEFORE INSERT OR UPDATE OR DELETE ON pgjobdb_supersession.handoffs
 FOR EACH ROW EXECUTE FUNCTION pgjobdb._project_row_guard('tenant_id');
CREATE TRIGGER project_admission_truncate BEFORE TRUNCATE ON pgjobdb_supersession.handoffs
 FOR EACH STATEMENT EXECUTE FUNCTION pgjobdb._project_no_truncate();
CREATE TRIGGER project_admission_row BEFORE INSERT OR UPDATE OR DELETE ON pgjobdb_supersession.links
 FOR EACH ROW EXECUTE FUNCTION pgjobdb._project_row_guard('tenant_id');
CREATE TRIGGER project_admission_truncate BEFORE TRUNCATE ON pgjobdb_supersession.links
 FOR EACH STATEMENT EXECUTE FUNCTION pgjobdb._project_no_truncate();`

type SupersessionReceipt struct {
	Binding  string `json:"binding"`
	Contract string `json:"contract"`
}

func hasSupersession(ctx context.Context, query Queryer) (bool, error) {
	var present bool
	err := query.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_namespace WHERE nspname='pgjobdb_supersession')`).Scan(&present)
	return present, err
}

func supersessionBinding(ctx context.Context, query Queryer) (string, error) {
	var payload, certificate []byte
	var present bool
	if err := query.QueryRowContext(ctx, `SELECT payload,to_regclass('pgjobdb.project_goal_retirement_upgrade') IS NOT NULL
		FROM pgjobdb.project_installation WHERE singleton=1`).Scan(&payload, &present); err != nil {
		return "", err
	}
	if present {
		if err := query.QueryRowContext(ctx, `SELECT to_jsonb(c) FROM pgjobdb.project_goal_retirement_upgrade c WHERE singleton=1`).Scan(&certificate); err != nil {
			return "", err
		}
	}
	return Digest([]byte(fmt.Sprintf("pgjobdb-supersession/1:%s:%s:%s", Digest([]byte(supersessionDDL)), Digest(payload), Digest(certificate)))), nil
}

const supersessionCatalog = `WITH ns AS (
 SELECT * FROM pg_namespace WHERE nspname='pgjobdb_supersession'
), rel AS (
 SELECT c.* FROM pg_class c JOIN ns ON ns.oid=c.relnamespace
), con AS (
 SELECT c.* FROM pg_constraint c JOIN ns ON ns.oid=c.connamespace
), objects AS (
 SELECT 'schema' AS kind,to_jsonb(ns) AS value FROM ns
 UNION ALL SELECT 'namespace member',to_jsonb(d) FROM pg_depend d JOIN ns ON
  d.refclassid='pg_namespace'::regclass AND d.refobjid=ns.oid
 UNION ALL SELECT 'relation',jsonb_build_array(oid,relname,reltype,relowner,relam,reltablespace,
  relpersistence,relkind,relispartition,relrowsecurity,relforcerowsecurity,relreplident,relacl,reloptions) FROM rel
 UNION ALL SELECT 'column',jsonb_build_array(a.attrelid,a.attnum,a.attname,a.atttypid,a.atttypmod,a.attcollation,
  a.attnotnull,a.attidentity,a.attgenerated,a.attisdropped,a.attacl,pg_get_expr(d.adbin,d.adrelid))
  FROM pg_attribute a JOIN rel ON rel.oid=a.attrelid LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attnum>0
 UNION ALL SELECT 'constraint',jsonb_build_array(to_jsonb(con),pg_get_constraintdef(oid)) FROM con
 UNION ALL SELECT 'index',jsonb_build_array(to_jsonb(i),pg_get_indexdef(i.indexrelid)) FROM pg_index i JOIN rel ON rel.oid=i.indrelid
 UNION ALL SELECT 'trigger',jsonb_build_array(to_jsonb(t),pg_get_triggerdef(t.oid)) FROM pg_trigger t
  WHERE t.tgrelid IN (SELECT oid FROM rel) OR t.tgconstraint IN (SELECT oid FROM con)
 UNION ALL SELECT 'policy',to_jsonb(p) FROM pg_policy p JOIN rel ON rel.oid=p.polrelid
 UNION ALL SELECT 'rule',to_jsonb(r) FROM pg_rewrite r JOIN rel ON rel.oid=r.ev_class
 UNION ALL SELECT 'inheritance',to_jsonb(i) FROM pg_inherits i WHERE i.inhrelid IN (SELECT oid FROM rel) OR i.inhparent IN (SELECT oid FROM rel)
) SELECT jsonb_agg(jsonb_build_array(kind,value) ORDER BY kind COLLATE "C",value::text COLLATE "C") FROM objects`

func supersessionStructure(ctx context.Context, query Queryer) (string, error) {
	var raw []byte
	if err := query.QueryRowContext(ctx, supersessionCatalog).Scan(&raw); err != nil {
		return "", err
	}
	return Digest(raw), nil
}

func checkSupersessionLayout(ctx context.Context, query Queryer) error {
	var valid bool
	err := query.QueryRowContext(ctx, `WITH ns AS (SELECT oid,nspowner,nspacl FROM pg_namespace WHERE nspname='pgjobdb_supersession'),
		relations AS (SELECT c.* FROM pg_class c JOIN ns ON ns.oid=c.relnamespace),
		constraints AS (SELECT c.* FROM pg_constraint c JOIN ns ON ns.oid=c.connamespace)
	SELECT current_setting('session_replication_role')='origin'
	 AND NOT EXISTS(SELECT FROM ns CROSS JOIN LATERAL aclexplode(ns.nspacl) WHERE grantee=0)
	 AND NOT EXISTS(SELECT FROM relations CROSS JOIN LATERAL aclexplode(relacl) WHERE grantee=0)
	 AND NOT EXISTS(SELECT FROM pg_attribute JOIN relations ON relations.oid=attrelid
	  CROSS JOIN LATERAL aclexplode(attacl) WHERE grantee=0)
	 AND (SELECT count(*)=6 AND bool_and(relowner=ns.nspowner AND relpersistence='p' AND NOT relispartition AND NOT relrowsecurity
	  AND ((relkind='r' AND relname IN ('installation','handoffs','links')) OR
	       (relkind='i' AND relname IN ('installation_pkey','handoffs_pkey','links_pkey')))) FROM relations CROSS JOIN ns)
	 AND (SELECT count(*)=12 AND count(*) FILTER (WHERE contype='f' AND confrelid='pgjobdb.job_facts'::regclass AND convalidated)=4 FROM constraints WHERE contype<>'n')
	 AND NOT EXISTS(SELECT FROM pg_proc p JOIN ns ON p.pronamespace=ns.oid)
	 AND NOT EXISTS(SELECT FROM pg_type t JOIN ns ON t.typnamespace=ns.oid
	  WHERE t.typrelid NOT IN (SELECT oid FROM relations) AND t.typelem NOT IN (SELECT reltype FROM relations WHERE reltype<>0))
	 AND (SELECT count(*)=4 AND bool_and(tgenabled='O' AND tgqual IS NULL AND (
	  (tgname='project_admission_row' AND tgtype=31 AND tgfoid='pgjobdb._project_row_guard()'::regprocedure AND tgargs=$1) OR
	  (tgname='project_admission_truncate' AND tgtype=34 AND tgfoid='pgjobdb._project_no_truncate()'::regprocedure AND tgnargs=0)))
	  FROM pg_trigger WHERE NOT tgisinternal AND tgrelid IN (SELECT oid FROM relations))`, []byte("tenant_id\x00")).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("invalid logged tables, guards, or session settings for supersession storage")
	}
	return nil
}

func checkSupersessionServingRole(ctx context.Context, query Queryer, role string) error {
	var allowed bool
	err := query.QueryRowContext(ctx, `WITH n AS (
		SELECT oid FROM pg_namespace WHERE nspname='pgjobdb_supersession'
	), tables AS (
		SELECT c.oid,c.relname FROM pg_class c JOIN n ON n.oid=c.relnamespace WHERE c.relkind='r'
	), actor AS (
		SELECT oid FROM pg_roles WHERE rolname=COALESCE(NULLIF($1,''),current_user)
	), login AS (
		SELECT usesysid AS oid FROM pg_catalog.pg_stat_activity WHERE pid=pg_backend_pid() AND usesysid IS NOT NULL
	), roots AS (
		SELECT oid FROM actor UNION SELECT oid FROM pg_roles WHERE $1='' AND rolname=session_user
		UNION SELECT oid FROM login WHERE $1=''
	), reachable AS (
		SELECT r.* FROM pg_roles r WHERE EXISTS(SELECT FROM roots WHERE pg_has_role(roots.oid,r.oid,'MEMBER'))
	), owners AS (
		SELECT nspowner AS oid FROM pg_namespace WHERE nspname IN ('pgjobdb_supersession','pgjobdb')
		UNION SELECT relowner FROM pg_class WHERE oid='pgjobdb.job_facts'::regclass
		UNION SELECT proowner FROM pg_proc WHERE oid IN ('pgjobdb._project_row_guard()'::regprocedure,
		 'pgjobdb._project_no_truncate()'::regprocedure,'pgjobdb._project_write_check(text)'::regprocedure)
	)
	SELECT ($1<>'' OR EXISTS(SELECT FROM login)) AND has_schema_privilege(actor.oid,n.oid,'USAGE')
	 AND (SELECT count(*)=3 AND bool_and(
	  has_table_privilege(actor.oid,oid,'SELECT') AND
	  CASE relname WHEN 'installation' THEN true WHEN 'links' THEN has_table_privilege(actor.oid,oid,'INSERT')
	   WHEN 'handoffs' THEN has_table_privilege(actor.oid,oid,'INSERT') AND has_column_privilege(actor.oid,oid,'outcome','UPDATE')
	   ELSE false END
	 ) FROM tables)
	 AND NOT EXISTS(SELECT FROM reachable r WHERE
	  r.rolsuper OR r.rolcreaterole OR r.oid IN (SELECT oid FROM owners)
	  OR r.rolname IN ('pg_write_server_files','pg_read_server_files','pg_execute_server_program')
	  OR has_parameter_privilege(r.oid,'session_replication_role','SET')
	  OR has_schema_privilege(r.oid,n.oid,'CREATE')
	  OR EXISTS(SELECT FROM tables t WHERE
	   has_table_privilege(r.oid,t.oid,'UPDATE,DELETE,TRUNCATE,TRIGGER,REFERENCES')
	   OR (t.relname='installation' AND has_any_column_privilege(r.oid,t.oid,'INSERT'))
	   OR EXISTS(SELECT FROM pg_attribute a WHERE a.attrelid=t.oid AND a.attnum>0 AND NOT a.attisdropped
	    AND (t.relname<>'handoffs' OR a.attname<>'outcome') AND has_column_privilege(r.oid,t.oid,a.attnum,'UPDATE'))))
	 FROM n,actor`, role).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return fmt.Errorf("supersession storage privileges are not suitable for the runtime role")
	}
	return nil
}

func VerifySupersessionServingRole(ctx context.Context, query Queryer) error {
	return checkSupersessionServingRole(ctx, query, "")
}

// VerifySupersession distinguishes a wholly absent extension from any failed
// verification. Its caller must verify the base project contract first.
func VerifySupersession(ctx context.Context, query Queryer) (bool, error) {
	present, err := hasSupersession(ctx, query)
	if err != nil || !present {
		return false, err
	}
	_, err = readSupersession(ctx, query)
	if err != nil {
		return false, fmt.Errorf("verify supersession storage: %w", err)
	}
	return true, nil
}

func readSupersession(ctx context.Context, query Queryer) (SupersessionReceipt, error) {
	var receipt SupersessionReceipt
	if err := query.QueryRowContext(ctx, `SELECT binding,contract FROM pgjobdb_supersession.installation WHERE singleton=1`).Scan(&receipt.Binding, &receipt.Contract); err != nil {
		return receipt, err
	}
	if err := checkSupersessionLayout(ctx, query); err != nil {
		return receipt, err
	}
	binding, err := supersessionBinding(ctx, query)
	if err != nil {
		return receipt, err
	}
	contract, err := supersessionStructure(ctx, query)
	if err != nil {
		return receipt, err
	}
	if receipt.Binding != binding || receipt.Contract != contract {
		return receipt, fmt.Errorf("supersession installation binding or catalog contract differs")
	}
	return receipt, nil
}

func InstallSupersession(ctx context.Context, tx *sql.Tx, runtimeRole string) (SupersessionReceipt, error) {
	var receipt SupersessionReceipt
	present, err := hasSupersession(ctx, tx)
	if err != nil {
		return receipt, err
	}
	if present {
		receipt, err = readSupersession(ctx, tx)
		if err == nil && runtimeRole != "" {
			err = checkSupersessionServingRole(ctx, tx, runtimeRole)
		}
		return receipt, err
	}
	if runtimeRole == "" {
		return receipt, fmt.Errorf("installing supersession requires --runtime-role for the restricted serving login")
	}
	if err = ValidateServingLogin(ctx, tx, runtimeRole); err != nil {
		return receipt, err
	}
	if _, err = tx.ExecContext(ctx, supersessionDDL); err != nil {
		return receipt, err
	}
	if err = checkSupersessionLayout(ctx, tx); err != nil {
		return receipt, err
	}
	role := pq.QuoteIdentifier(runtimeRole)
	if _, err = tx.ExecContext(ctx, `GRANT USAGE ON SCHEMA pgjobdb_supersession TO `+role+`;
			GRANT SELECT ON pgjobdb_supersession.installation TO `+role+`;
			GRANT SELECT,INSERT ON pgjobdb_supersession.handoffs,pgjobdb_supersession.links TO `+role+`;
			GRANT UPDATE(outcome) ON pgjobdb_supersession.handoffs TO `+role); err != nil {
		return receipt, err
	}
	if err = checkSupersessionServingRole(ctx, tx, runtimeRole); err != nil {
		return receipt, err
	}
	receipt.Binding, err = supersessionBinding(ctx, tx)
	if err != nil {
		return receipt, err
	}
	receipt.Contract, err = supersessionStructure(ctx, tx)
	if err != nil {
		return receipt, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO pgjobdb_supersession.installation VALUES (1,$1,$2)`, receipt.Binding, receipt.Contract); err != nil {
		return receipt, err
	}
	return readSupersession(ctx, tx)
}
