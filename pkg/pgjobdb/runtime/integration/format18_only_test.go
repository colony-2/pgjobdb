package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func format18DB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func initFormat18CLI(t *testing.T, ctx context.Context, dsn, role string) (string, string, error) {
	t.Helper()
	cli := os.Getenv("PGJOBDB_TEST_CLI")
	require.NotEmpty(t, cli, "verification must supply the candidate CLI")
	command := exec.CommandContext(ctx, cli, "project", "postgres", "installation", "initialize",
		"--runtime-role", role, "--participants-sha256", projectfixture.Participants)
	command.Env = append(os.Environ(), "JOBDB_POSTGRES_DSN="+dsn)
	var stderr bytes.Buffer
	command.Stderr = &stderr
	stdout, err := command.Output()
	return string(stdout), stderr.String(), err
}

func completeFormat18Job(t *testing.T, ctx context.Context, runtime *pgruntime.Runtime, tenant, id string, content []byte) jobdb.JobKey {
	t.Helper()
	handle, err := runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: tenant, JobID: id, Cell: "format18", JobType: "format18", Data: jobdb.NewTaskDataOrPanic("retained input"),
	}})
	require.NoError(t, err)
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: handle.JobKey, WorkerID: "format18-worker", Routes: []jobdb.Route{{JobType: "format18"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	request := jobdb.CompleteExecutionRequest{Status: "success", Chapter: &jobdb.Chapter{
		Ordinal: 1, TaskType: "format18", CreatedAt: time.Now().UTC(),
		Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"retained output"`)}}},
	}}
	if len(content) > 0 {
		request.ArtifactUploads = []jobdb.ArtifactUpload{{Name: "retained.bin", Size: int64(len(content)), Open: func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(content)), nil
		}}}
	}
	require.NoError(t, runtime.CompleteJobWithLeaseByID(ctx, handle.JobKey, lease.LeaseID(), "format18-worker", request))
	readFormat18Job(t, ctx, runtime, handle.JobKey, content)
	return handle.JobKey
}

func readFormat18Job(t testing.TB, ctx context.Context, runtime *pgruntime.Runtime, key jobdb.JobKey, content []byte) {
	t.Helper()
	job, err := runtime.GetJob(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "success", job.CompletionStatus)
	chapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 1})
	require.NoError(t, err)
	outcome, ok := chapter.Body.(jobdb.JobAttemptOutcomeChapter)
	require.True(t, ok)
	require.Equal(t, []byte(`"retained output"`), outcome.Outcome.(jobdb.ApplicationOutputOutcome).Output.Data)
	if len(content) > 0 {
		require.Len(t, chapter.Artifacts, 1)
		artifact, err := runtime.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Ordinal: 1, Name: "retained.bin", Digest: chapter.Artifacts[0].Digest})
		require.NoError(t, err)
		stream, err := artifact.Open()
		require.NoError(t, err)
		defer stream.Close()
		got, err := io.ReadAll(stream)
		require.NoError(t, err)
		require.Equal(t, content, got)
	}
}

func prepareFormat18Runtime(t *testing.T) (context.Context, *sql.DB, string, string, string, pgruntime.Config) {
	t.Helper()
	ctx := projectfixture.Context(celltest.Context(context.Background()))
	dsn := databaseDSNFactory(t, os.Getenv("PGJOBDB_FORMAT18_TEST_DSN"), nil)(t)
	db := format18DB(t, dsn)
	role, servingDSN, _ := projectfixture.ServingLogin(t, db, dsn)
	stdout, staged, err := initFormat18CLI(t, ctx, dsn, role)
	require.NoError(t, err, staged)
	require.Contains(t, stdout, `"committed":true`)
	var format int
	var receipt []byte
	require.NoError(t, db.QueryRowContext(ctx, `SELECT i.format_version,p.payload FROM pgjobdb.installation i CROSS JOIN pgjobdb.project_installation p`).Scan(&format, &receipt))
	require.Equal(t, 18, format)
	var installed projects.Receipt
	require.NoError(t, json.Unmarshal(receipt, &installed))
	require.Equal(t, 18, installed.SchedulerFormat)
	require.NotEmpty(t, installed.Structure)
	project, err := projects.NewControl(db, nil).CreateProject(ctx, jobdb.CreateProjectRequest{Name: "format18", RequestID: "format18"})
	require.NoError(t, err)
	artifactDir := t.TempDir()
	config := pgruntime.Config{BlobStoreURI: "blobfs://" + artifactDir, MaxInlineArtifactBytes: 1}
	runtime, err := pgruntime.OpenDSN(ctx, servingDSN, config)
	require.NoError(t, err)
	defer runtime.Close(ctx)
	_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: project.Project.ID, Name: "format18", Repo: "example.test/format18"})
	require.NoError(t, err)
	return ctx, db, servingDSN, project.Project.ID, artifactDir, config
}

func TestPostgresFormat18FreshInitializeAndRun(t *testing.T) {
	ctx, _, servingDSN, tenant, _, config := prepareFormat18Runtime(t)
	serving := format18DB(t, servingDSN)
	for _, statement := range []string{
		`UPDATE pgjobdb.installation SET installed_at = now()`,
		`UPDATE pgjobdb.project_installation SET payload = payload`,
		`ALTER TABLE pgjobdb.job_facts DISABLE TRIGGER project_admission_row`,
	} {
		_, err := serving.ExecContext(ctx, statement)
		require.ErrorContains(t, err, "pq:")
		var postgresError *pq.Error
		require.ErrorAs(t, err, &postgresError)
		require.Equal(t, pq.ErrorCode("42501"), postgresError.Code)
	}
	runtime, err := pgruntime.OpenDSN(ctx, servingDSN, config)
	require.NoError(t, err)
	defer runtime.Close(ctx)
	completeFormat18Job(t, ctx, runtime, tenant, "fresh-job", nil)
}

func TestPostgresFormat18ReopenWithoutWrites(t *testing.T) {
	ctx, db, servingDSN, tenant, artifactDir, config := prepareFormat18Runtime(t)
	runtime, err := pgruntime.OpenDSN(ctx, servingDSN, config)
	require.NoError(t, err)
	content := []byte{0, 1, 127, 255, 9, 32}
	key := completeFormat18Job(t, ctx, runtime, tenant, "retained-job", content)
	require.NoError(t, runtime.Close(ctx))
	before := format18Snapshot(t, ctx, db, artifactDir)
	require.NoError(t, (installer.Installer{DB: db}).Apply(ctx))
	runtime, err = pgruntime.OpenDSN(ctx, servingDSN, config)
	require.NoError(t, err)
	defer runtime.Close(ctx)
	readFormat18Job(t, ctx, runtime, key, content)
	require.Equal(t, before, format18Snapshot(t, ctx, db, artifactDir))
	completeFormat18Job(t, ctx, runtime, tenant, "reopened-job", nil)
}

func format18Snapshot(t testing.TB, ctx context.Context, db *sql.DB, artifactDir string) [32]byte {
	t.Helper()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	require.NoError(t, err)
	defer tx.Rollback()
	const catalog = `WITH namespaces AS (SELECT * FROM pg_namespace WHERE nspname NOT IN ('pg_catalog','information_schema') AND oid<>99 AND nspname NOT LIKE 'pg_toast%'),
 relations AS (SELECT c.* FROM pg_class c JOIN namespaces n ON n.oid=c.relnamespace),
 objects AS (
 SELECT jsonb_build_array('schema',nspname,nspowner,nspacl) AS def FROM namespaces
 UNION ALL SELECT jsonb_build_array('relation',oid,relname,relnamespace,relkind,relowner,relacl,relrowsecurity,relforcerowsecurity,reloptions, CASE WHEN relkind IN ('v','m') THEN pg_get_viewdef(oid) END) FROM relations
 UNION ALL SELECT jsonb_build_array('column',attrelid,attnum,attname,atttypid,atttypmod,attnotnull,attisdropped,attacl,pg_get_expr(adbin,adrelid)) FROM pg_attribute LEFT JOIN pg_attrdef ON adrelid=attrelid AND adnum=attnum WHERE attrelid IN (SELECT oid FROM relations) AND attnum>0
		UNION ALL SELECT jsonb_build_array('index',indexrelid,pg_get_indexdef(indexrelid),indisvalid,indisready) FROM pg_index WHERE indrelid IN (SELECT oid FROM relations)
 UNION ALL SELECT jsonb_build_array('constraint',conrelid,conname,pg_get_constraintdef(oid),convalidated) FROM pg_constraint WHERE conrelid IN (SELECT oid FROM relations)
 UNION ALL SELECT jsonb_build_array('trigger',tgrelid,tgname,pg_get_triggerdef(oid),tgenabled) FROM pg_trigger WHERE NOT tgisinternal AND tgrelid IN (SELECT oid FROM relations)
 UNION ALL SELECT jsonb_build_array('function',oid,proowner,proacl,pg_get_functiondef(oid)) FROM pg_proc WHERE pronamespace IN (SELECT oid FROM namespaces) AND prokind<>'a'
 UNION ALL SELECT jsonb_build_array('cast',to_jsonb(c)) FROM pg_catalog.pg_cast c WHERE oid>=16384
 ) SELECT coalesce(jsonb_agg(def ORDER BY def::text COLLATE "C"),'[]') FROM objects`
	var schema []byte
	require.NoError(t, tx.QueryRowContext(ctx, catalog).Scan(&schema))
	tables, err := tx.QueryContext(ctx, `SELECT format('%I.%I',n.nspname,c.relname), c.relkind='S' FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 WHERE c.relkind IN ('r','m','S') AND n.nspname NOT IN ('pg_catalog','information_schema') AND n.nspname NOT LIKE 'pg_toast%' ORDER BY n.nspname COLLATE "C",c.relname COLLATE "C"`)
	require.NoError(t, err)
	type relation struct {
		name     string
		sequence bool
	}
	var names []relation
	for tables.Next() {
		var rel relation
		require.NoError(t, tables.Scan(&rel.name, &rel.sequence))
		names = append(names, rel)
	}
	require.NoError(t, tables.Err())
	require.NoError(t, tables.Close())
	hash := sha256.New()
	fmt.Fprintf(hash, "%d:%s", len(schema), schema)
	for _, rel := range names {
		var rows []byte
		query := `SELECT coalesce(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text COLLATE "C"),'[]') FROM ONLY ` + rel.name + ` r`
		if rel.sequence {
			query = `SELECT jsonb_build_array(last_value, log_cnt, is_called) FROM ` + rel.name
		}
		require.NoError(t, tx.QueryRowContext(ctx, query).Scan(&rows))
		fmt.Fprintf(hash, "%q:%d:%s", rel.name, len(rows), rows)
	}
	require.NoError(t, filepath.WalkDir(artifactDir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		content, err := os.ReadFile(path)
		if err == nil {
			fmt.Fprintf(hash, "%q:%x", path, sha256.Sum256(content))
		}
		return err
	}))
	digest := [32]byte(hash.Sum(nil))
	t.Logf("snapshot of schema and ACLs, user casts, %d relations (including marker and receipts), and shared file bytes: %x", len(names), digest)
	return digest
}

func TestPostgresFormat18RejectStandaloneCastWithoutWrites(t *testing.T) {
	makeDB := databaseDSNFactory(t, os.Getenv("PGJOBDB_FORMAT18_TEST_DSN"), nil)
	const diagnostic = "pgjobdb: occupied storage without an installation marker; format 18 is required"
	const markerQuery = `SELECT pg_catalog.to_regclass('pgjobdb.installation') IS NOT NULL`
	for _, entryPoint := range []string{"raw_bootstrap", "installer_apply", "public_initialize"} {
		t.Run(entryPoint, func(t *testing.T) {
			ctx := projectfixture.Context(celltest.Context(context.Background()))
			dsn := makeDB(t)
			db := format18DB(t, dsn)
			role, _, _ := projectfixture.ServingLogin(t, db, dsn)
			_, err := db.ExecContext(ctx, `CREATE CAST (pg_catalog.uuid AS pg_catalog.text) WITH INOUT`)
			require.NoError(t, err)
			var hasDependency bool
			require.NoError(t, db.QueryRowContext(ctx, `SELECT EXISTS (
 SELECT FROM pg_catalog.pg_depend d WHERE d.classid='pg_catalog.pg_cast'::pg_catalog.regclass AND d.objid=c.oid)
 FROM pg_catalog.pg_cast c WHERE c.castsource='pg_catalog.uuid'::pg_catalog.regtype
 AND c.casttarget='pg_catalog.text'::pg_catalog.regtype AND c.castmethod='i'`).Scan(&hasDependency))
			require.False(t, hasDependency, "fixture must be invisible to the pg_depend check")
			dir := t.TempDir()
			before := format18Snapshot(t, ctx, db, dir)
			var markerPresent bool
			require.NoError(t, db.QueryRowContext(ctx, markerQuery).Scan(&markerPresent))
			require.False(t, markerPresent)

			switch entryPoint {
			case "raw_bootstrap":
				connection, err := db.Conn(ctx)
				require.NoError(t, err)
				_, installErr := connection.ExecContext(ctx, pgjobdb.SQL)
				_, err = connection.ExecContext(ctx, `ROLLBACK`)
				require.NoError(t, err)
				require.NoError(t, connection.Close())
				assert.ErrorContains(t, installErr, diagnostic)
			case "installer_apply":
				assert.ErrorContains(t, (installer.Installer{DB: db}).Apply(ctx), diagnostic)
			case "public_initialize":
				stdout, stderr, err := initFormat18CLI(t, ctx, dsn, role)
				assert.Error(t, err)
				assert.Empty(t, stdout)
				assert.Contains(t, stderr, diagnostic)
			}

			require.NoError(t, db.QueryRowContext(ctx, markerQuery).Scan(&markerPresent))
			assert.False(t, markerPresent, "refusal must not create a marker")
			require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
		})
	}
}

func TestPostgresFormat18RejectInvalidWithoutWrites(t *testing.T) {
	makeDB := databaseDSNFactory(t, os.Getenv("PGJOBDB_FORMAT18_TEST_DSN"), nil)
	for _, fixture := range []struct {
		name, damage, diagnostic string
		bootstrap                bool
	}{
		{"noncurrent", `ALTER TABLE pgjobdb.installation DROP CONSTRAINT installation_format_version_check; UPDATE pgjobdb.installation SET format_version=731`, "unsupported installation; format 18 is required", true},
		{"no_row", `DELETE FROM pgjobdb.installation`, "format 18 is required", true},
		{"null", `ALTER TABLE pgjobdb.installation ALTER COLUMN format_version DROP NOT NULL; UPDATE pgjobdb.installation SET format_version=NULL`, "damaged installation marker", true},
		{"wrong_name", `ALTER TABLE pgjobdb.installation DROP CONSTRAINT installation_name_check; UPDATE pgjobdb.installation SET name='other'`, "format 18 is required", true},
		{"wrong_type", `ALTER TABLE pgjobdb.installation DROP CONSTRAINT installation_format_version_check; ALTER TABLE pgjobdb.installation ALTER COLUMN format_version TYPE text`, "damaged installation marker", true},
		{"duplicate", `ALTER TABLE pgjobdb.installation DROP CONSTRAINT installation_pkey; INSERT INTO pgjobdb.installation SELECT * FROM pgjobdb.installation`, "format 18 is required", true},
		{"view", `ALTER TABLE pgjobdb.installation RENAME TO original_marker; CREATE VIEW pgjobdb.installation AS SELECT * FROM pgjobdb.original_marker`, "damaged installation marker", true},
		{"rls", `ALTER TABLE pgjobdb.installation ENABLE ROW LEVEL SECURITY`, "damaged installation marker", true},
		{"missing", `DROP TABLE pgjobdb.installation`, "occupied storage without an installation marker", true},
		{"damaged_18", `ALTER TABLE pgjobdb.job_facts DISABLE TRIGGER immutable_restart_source`, "altered protection", true},
		{"standalone_sequence", `CREATE SEQUENCE public.standalone`, "occupied storage without an installation marker", false},
		{"standalone_function", `CREATE FUNCTION public.standalone() RETURNS int LANGUAGE sql AS 'SELECT 1'`, "occupied storage without an installation marker", false},
		{"unmarked_shared", `CREATE TABLE public.jobdb_configuration(tenant_id text PRIMARY KEY, snapshot bytea); INSERT INTO public.jobdb_configuration VALUES ('kept','retained')`, "occupied storage without an installation marker", false},
		{"foreign_table", `CREATE FOREIGN DATA WRAPPER fixture; CREATE SERVER fixture FOREIGN DATA WRAPPER fixture; CREATE FOREIGN TABLE public.fixture(id int) SERVER fixture`, "occupied storage without an installation marker", false},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			ctx := projectfixture.Context(celltest.Context(context.Background()))
			dsn := makeDB(t)
			db := format18DB(t, dsn)
			role, _, _ := projectfixture.ServingLogin(t, db, dsn)
			install := installer.Installer{DB: db}
			if fixture.bootstrap {
				require.NoError(t, install.Apply(ctx))
			}
			_, err := db.ExecContext(ctx, fixture.damage)
			require.NoError(t, err)
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "retained"), []byte{0, 2, 255}, 0600))
			before := format18Snapshot(t, ctx, db, dir)
			require.ErrorContains(t, install.Apply(ctx), fixture.diagnostic)
			require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
			connection, err := db.Conn(ctx)
			require.NoError(t, err)
			_, rawErr := connection.ExecContext(ctx, pgjobdb.SQL)
			_, err = connection.ExecContext(ctx, `ROLLBACK`)
			require.NoError(t, err)
			require.NoError(t, connection.Close())
			freshOnlyDiagnostic := fixture.diagnostic
			if fixture.name == "damaged_18" {
				freshOnlyDiagnostic = "fresh initialization requires empty storage"
			}
			require.ErrorContains(t, rawErr, freshOnlyDiagnostic)
			require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
			stdout, stderr, err := initFormat18CLI(t, ctx, dsn, role)
			require.Error(t, err)
			require.Empty(t, stdout)
			require.Contains(t, stderr, freshOnlyDiagnostic)
			require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
			runtime, err := pgruntime.NewSQLDB(ctx, db, pgruntime.Config{BlobStoreURI: "blobfs://" + dir})
			require.Nil(t, runtime)
			require.ErrorContains(t, err, fixture.diagnostic)
			require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
			require.ErrorContains(t, projects.PrepareShared(ctx, db), fixture.diagnostic)
			require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
			if fixture.name == "noncurrent" || fixture.name == "missing" || fixture.name == "damaged_18" {
				inventory := projects.Inventory{Protocol: projects.Protocol, ParticipantsSHA256: projectfixture.Participants,
					ResourcesSHA256: strings.Repeat("a", 64), StructureSHA256: strings.Repeat("b", 64), TenantIDs: []string{}, ExternalIDs: []string{}}
				_, err = projects.Install(ctx, db, inventory, nil, io.Discard)
				require.ErrorContains(t, err, fixture.diagnostic)
				require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
				_, err = projects.EnableSupersession(ctx, db, io.Discard, projects.SupersessionOptions{RuntimeRole: role})
				require.ErrorContains(t, err, fixture.diagnostic)
				require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
			}
		})
	}
	t.Run("unreadable_marker", func(t *testing.T) {
		ctx := context.Background()
		dsn := makeDB(t)
		db := format18DB(t, dsn)
		require.NoError(t, (installer.Installer{DB: db}).Apply(ctx))
		role, readerDSN, _ := projectfixture.ServingLogin(t, db, dsn)
		_, err := db.ExecContext(ctx, `GRANT USAGE ON SCHEMA pgjobdb TO `+pq.QuoteIdentifier(role))
		require.NoError(t, err)
		reader := format18DB(t, readerDSN)
		dir := t.TempDir()
		before := format18Snapshot(t, ctx, db, dir)
		install := installer.Installer{DB: reader}
		require.ErrorContains(t, install.Apply(ctx), "inspect installation marker")
		require.ErrorContains(t, install.Verify(ctx), "inspect installation marker")
		connection, err := reader.Conn(ctx)
		require.NoError(t, err)
		defer connection.Close()
		_, err = connection.ExecContext(ctx, pgjobdb.SQL)
		require.ErrorContains(t, err, "permission denied for table installation")
		_, err = connection.ExecContext(ctx, "ROLLBACK")
		require.NoError(t, err)
		require.Equal(t, before, format18Snapshot(t, ctx, db, dir))
	})
}

func TestPostgresFormat18CooperatingInitializers(t *testing.T) {
	dsn := databaseDSNFactory(t, os.Getenv("PGJOBDB_FORMAT18_TEST_DSN"), nil)(t)
	db := format18DB(t, dsn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := make(chan struct{})
	outcomes := make(chan error, 2)
	go func() {
		<-start
		outcomes <- (installer.Installer{DB: db}).Initialize(ctx)
	}()
	go func() {
		<-start
		connection, err := db.Conn(ctx)
		if err == nil {
			_, err = connection.ExecContext(ctx, pgjobdb.SQL)
			if err != nil {
				_, _ = connection.ExecContext(ctx, "ROLLBACK")
			}
			_ = connection.Close()
		}
		outcomes <- err
	}()
	close(start)
	first, second := <-outcomes, <-outcomes
	if first == nil {
		require.ErrorContains(t, second, "format 18 is already installed")
	} else {
		require.ErrorContains(t, first, "format 18 is already installed")
		require.NoError(t, second)
	}
	require.NoError(t, (installer.Installer{DB: db}).Verify(ctx))
}
