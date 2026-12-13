package integration_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type supersessionFixture struct {
	t           *testing.T
	ctx         context.Context
	dsn         string
	servingDSN  string
	servingRole string
	db          *sql.DB
	config      pgruntime.Config
	runtime     *pgruntime.Runtime
}

func newSupersessionFixture(t *testing.T) *supersessionFixture {
	fixture := &supersessionFixture{t: t, ctx: celltest.Context(context.Background()),
		dsn:    databaseDSNFactory(t, os.Getenv("PGJOBDB_SUPERSESSION_TEST_DSN"), nil)(t),
		config: pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()}}
	var err error
	fixture.db, err = sql.Open("postgres", fixture.dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fixture.db.Close()) })
	role, servingDSN, grantBase := projectfixture.ServingLogin(t, fixture.db, fixture.dsn)
	fixture.servingRole, fixture.servingDSN = role, servingDSN
	require.NoError(t, projectfixture.PrepareWithSupersession(fixture.ctx, fixture.db, fixture.options()))
	grantBase()
	fixture.reopen()
	t.Cleanup(func() { require.NoError(t, fixture.runtime.Close(fixture.ctx)) })
	_, err = fixture.runtime.CreateCell(fixture.ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	return fixture
}

func (fixture *supersessionFixture) options() projects.SupersessionOptions {
	return projects.SupersessionOptions{RuntimeRole: fixture.servingRole}
}

func (fixture *supersessionFixture) reopen() {
	fixture.t.Helper()
	if fixture.runtime != nil {
		require.NoError(fixture.t, fixture.runtime.Close(fixture.ctx))
	}
	var err error
	fixture.runtime, err = pgruntime.OpenDSN(fixture.ctx, fixture.servingDSN, fixture.config)
	require.NoError(fixture.t, err)
	require.True(fixture.t, fixture.runtime.SupportsJobSupersession())
}

func supersessionRequest(id, predecessor string) jobdb.SubmitJobRequest {
	request := availabilityRequest(id, nil)
	request.Job.Supersede = predecessor
	return request
}

type supersessionTransport func(*http.Request) (*http.Response, error)

func (transport supersessionTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}

func supersessionIngress(application http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := celltest.Context(request.Context())
		if request.Header.Get("Fixture-Alternate-Principal") != "" {
			authority, _ := jobdb.CellAuthorityFromContext(ctx)
			authority.Principal = "another-admin"
			ctx = jobdb.WithCellAuthority(ctx, authority)
		}
		ctx = jobdb.WithJobCancellationAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
		ctx = jobdb.WithJobReadAuthorizer(ctx, func(_ context.Context, key jobdb.JobKey) error {
			if key.JobId == request.Header.Get("Fixture-Withhold") {
				return jobdb.ErrCellForbidden
			}
			return nil
		})
		application.ServeHTTP(writer, request.WithContext(ctx))
	})
}

func (fixture *supersessionFixture) httpClient(withheld string, alternate, loseResponse bool) (*remote.Runtime, func()) {
	fixture.t.Helper()
	server := httptest.NewServer(supersessionIngress(remote.NewConsumerServer(fixture.runtime)))
	fixture.t.Cleanup(server.Close)
	transport := server.Client().Transport
	client, err := remote.New(server.URL, &http.Client{Transport: supersessionTransport(func(request *http.Request) (*http.Response, error) {
		request = request.Clone(request.Context())
		request.Header.Set("Fixture-Withhold", withheld)
		if alternate {
			request.Header.Set("Fixture-Alternate-Principal", "yes")
		}
		response, err := transport.RoundTrip(request)
		if err == nil && loseResponse && (request.Method == http.MethodPost || request.Method == http.MethodPut) && response.StatusCode < 300 {
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			return nil, errors.New("fixture lost successful HTTP response")
		}
		return response, err
	})})
	require.NoError(fixture.t, err)
	return client, server.Close
}

func (fixture *supersessionFixture) exec(query string) {
	fixture.t.Helper()
	_, err := fixture.db.ExecContext(fixture.ctx, query)
	require.NoError(fixture.t, err)
}

func (fixture *supersessionFixture) scalar(query string, args ...any) string {
	fixture.t.Helper()
	var value string
	require.NoError(fixture.t, fixture.db.QueryRowContext(fixture.ctx, query, args...).Scan(&value))
	return value
}

func TestPostgresSupersessionAtomicity(t *testing.T) {
	fixture := newSupersessionFixture(t)
	client, closeHTTP := fixture.httpClient("", false, false)
	old, err := client.SubmitJob(fixture.ctx, supersessionRequest("original", ""))
	require.NoError(t, err)
	request := supersessionRequest("replacement", old.JobKey.JobId)
	lease, err := fixture.runtime.GetJobLease(fixture.ctx, jobdb.GetJobLeaseRequest{JobKey: old.JobKey, WorkerID: "held-predecessor", Routes: []jobdb.Route{{JobType: "child"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	waiting := supersessionRequest("waiting-for-original", "")
	waiting.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: old.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}}
	dependent, err := client.SubmitJob(fixture.ctx, waiting)
	require.NoError(t, err)
	waitKey := jobdb.DependencyWaitKey{JobKey: dependent.JobKey, WaitID: "submission"}
	fixture.exec(`CREATE FUNCTION public.reject_handoff() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected handoff write failure'; END $$;
		CREATE TRIGGER reject_handoff BEFORE INSERT ON pgjobdb_supersession.handoffs FOR EACH ROW EXECUTE FUNCTION public.reject_handoff()`)
	_, err = client.SubmitJob(fixture.ctx, request)
	require.Error(t, err)
	require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb.job_facts WHERE job_id='replacement'`))
	require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb.job_preparations WHERE job_id='replacement' AND published`))
	require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.handoffs`))
	fixture.exec(`DROP TRIGGER reject_handoff ON pgjobdb_supersession.handoffs;
		CREATE TRIGGER reject_handoff BEFORE UPDATE ON pgjobdb_supersession.handoffs FOR EACH ROW EXECUTE FUNCTION public.reject_handoff()`)
	pending, err := client.SubmitJob(fixture.ctx, request)
	require.NoError(t, err)
	require.NotNil(t, pending.SupersedeOutcome)
	require.Equal(t, jobdb.SupersedeCancelFailed, pending.SupersedeOutcome.Status)
	require.Equal(t, "true", fixture.scalar(`SELECT published FROM pgjobdb.job_preparations WHERE job_id='replacement'`))
	require.Equal(t, "", fixture.scalar(`SELECT outcome FROM pgjobdb_supersession.handoffs`))
	require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb.jobs WHERE job_id='original'`))
	require.Equal(t, "held-predecessor", fixture.scalar(`SELECT lease_worker_id FROM pgjobdb.jobs WHERE job_id='original'`))
	require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb.jobs_archive WHERE job_id='original'`))
	require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.links`))
	require.NoError(t, pgjobdb.CompleteUnheldJob(fixture.ctx, fixture.db, "c2", pgjobdb.JobID(pending.JobKey.JobId), "fixture", pgjobdb.Completion{Status: pgjobdb.CompletionSuccess}))
	wait, err := client.GetDependencyWait(fixture.ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencyPending, wait.State)
	fixture.exec(`DROP FUNCTION public.reject_handoff() CASCADE`)
	closeHTTP()
	client, stop := fixture.httpProcess()
	defer stop()
	final, err := client.SubmitJob(fixture.ctx, request)
	require.NoError(t, err)
	require.Equal(t, pending.JobKey, final.JobKey)
	require.Equal(t, jobdb.SupersedeCancelled, final.SupersedeOutcome.Status)
	require.Equal(t, "cancelled", fixture.scalar(`SELECT outcome FROM pgjobdb_supersession.handoffs`))
	require.Equal(t, "replacement", fixture.scalar(`SELECT successor_id FROM pgjobdb_supersession.links`))
	require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb.jobs WHERE job_id='original'`))
	wait, err = client.GetDependencyWait(fixture.ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencyFailed, wait.State)
	require.Equal(t, old.JobKey.JobId, wait.Dependencies[0].Target.JobID)
}

func TestPostgresSupersessionReplay(t *testing.T) {
	if dsn := os.Getenv("PGJOBDB_SUPERSESSION_CHILD_DSN"); dsn != "" {
		serveSupersessionChild(t, dsn)
		return
	}
	fixture := newSupersessionFixture(t)
	client, closeHTTP := fixture.httpClient("", false, false)
	_, err := client.SubmitJob(fixture.ctx, supersessionRequest("original", ""))
	require.NoError(t, err)
	_, err = client.SubmitJob(fixture.ctx, supersessionRequest("another-original", ""))
	require.NoError(t, err)
	request := supersessionRequest("replacement", "original")
	lost, closeLost := fixture.httpClient("", false, true)
	_, err = lost.SubmitJob(fixture.ctx, request)
	require.ErrorContains(t, err, "fixture lost successful HTTP response")
	successor := fixture.scalar(`SELECT successor_id FROM pgjobdb_supersession.links WHERE predecessor_id='original'`)
	closeHTTP()
	closeLost()
	client, stop := fixture.httpProcess()
	defer stop()
	final, err := client.SubmitJob(fixture.ctx, request)
	require.NoError(t, err)
	require.Equal(t, successor, final.JobKey.JobId)
	require.Equal(t, jobdb.SupersedeCancelled, final.SupersedeOutcome.Status)
	for _, edit := range []func(*jobdb.SubmitJobRequest){
		func(request *jobdb.SubmitJobRequest) { request.Job.Supersede = "" },
		func(request *jobdb.SubmitJobRequest) { request.Job.Supersede = "another-original" },
		func(request *jobdb.SubmitJobRequest) { request.Job.Data = jobdb.NewTaskDataOrPanic("altered") },
	} {
		altered := request
		edit(&altered)
		_, err = client.SubmitJob(fixture.ctx, altered)
		require.Error(t, err)
	}
	other, _ := fixture.httpClient("", true, false)
	_, err = other.SubmitJob(fixture.ctx, request)
	require.ErrorIs(t, err, jobdb.ErrCellForbidden)
	require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.handoffs`))
	require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.links`))
	require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb.jobs WHERE job_id='another-original'`))
	prior, err := client.SubmitJob(fixture.ctx, supersessionRequest("restart-source", ""))
	require.NoError(t, err)
	require.NoError(t, client.CancelJob(fixture.ctx, jobdb.CancelJobRequest{JobKey: prior.JobKey}))
	restart := jobdb.SubmitRestartJobRequest{RequestID: "restart-handoff-id", Job: jobdb.SubmitRestartJob{
		Cell: "test", PriorJobKey: prior.JobKey, Supersede: "another-original",
	}}
	destination, err := client.SubmitRestartJob(fixture.ctx, restart)
	require.NoError(t, err)
	require.Equal(t, jobdb.SupersedeCancelled, destination.SupersedeOutcome.Status)
	stop()
	client, stopRestart := fixture.httpProcess()
	defer stopRestart()
	replay, err := client.SubmitRestartJob(fixture.ctx, restart)
	require.NoError(t, err)
	require.Equal(t, destination, replay)
	detail, err := client.GetJob(fixture.ctx, destination.JobKey)
	require.NoError(t, err)
	require.Equal(t, &prior.JobKey, detail.RestartSource)
	restart.Job.JobID = "inconsistent-destination"
	_, err = client.SubmitRestartJob(fixture.ctx, restart)
	require.Error(t, err)
	require.Equal(t, "2", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.handoffs`))
}

func (fixture *supersessionFixture) httpProcess() (*remote.Runtime, func()) {
	fixture.t.Helper()
	ctx, cancel := context.WithTimeout(fixture.ctx, 45*time.Second)
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPostgresSupersessionReplay$")
	command.Env = append(os.Environ(), "PGJOBDB_SUPERSESSION_CHILD_DSN="+fixture.servingDSN, "PGJOBDB_SUPERSESSION_CHILD_STORE="+fixture.config.BlobStoreURI)
	command.Stderr = os.Stderr
	stdout, err := command.StdoutPipe()
	require.NoError(fixture.t, err)
	require.NoError(fixture.t, command.Start())
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			_ = command.Wait()
		}
	}
	fixture.t.Cleanup(stop)
	address, err := bufio.NewReader(stdout).ReadString('\n')
	require.NoError(fixture.t, err, address)
	client, err := remote.New(strings.TrimSpace(address), &http.Client{Timeout: 10 * time.Second})
	require.NoError(fixture.t, err)
	return client, stop
}

func serveSupersessionChild(t *testing.T, dsn string) {
	backend, err := pgruntime.OpenDSN(context.Background(), dsn, pgruntime.Config{BlobStoreURI: os.Getenv("PGJOBDB_SUPERSESSION_CHILD_STORE")})
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, err = os.Stdout.WriteString("http://" + listener.Addr().String() + "\n")
	require.NoError(t, err)
	server := &http.Server{Handler: supersessionIngress(remote.NewConsumerServer(backend)), ReadHeaderTimeout: time.Second}
	require.NoError(t, server.Serve(listener))
}

func TestSupersessionInstallerRejectsIncompleteStorage(t *testing.T) {
	fixture := newSupersessionFixture(t)
	admin := projectfixture.Context(fixture.ctx)
	fixture.exec(`DROP SCHEMA pgjobdb_supersession CASCADE`)
	runtime, err := pgruntime.NewSQLDB(fixture.ctx, fixture.db, fixture.config)
	require.NoError(t, err)
	require.False(t, runtime.SupportsJobSupersession())
	_, err = runtime.SubmitJob(fixture.ctx, supersessionRequest("ordinary", ""))
	require.NoError(t, err)
	require.NoError(t, runtime.Close(fixture.ctx))
	base := schedulerSnapshot(t, fixture.ctx, fixture.db)
	blocker, err := fixture.db.BeginTx(fixture.ctx, nil)
	require.NoError(t, err)
	defer blocker.Rollback()
	_, err = blocker.ExecContext(fixture.ctx, `LOCK TABLE public.jobdb_chapter_stories IN ROW EXCLUSIVE MODE`)
	require.NoError(t, err)
	_, err = projects.EnableSupersession(admin, fixture.db, io.Discard, fixture.options())
	require.ErrorContains(t, err, "exclude project participant")
	require.NoError(t, blocker.Rollback())
	_, err = projects.EnableSupersession(admin, fixture.db, failingSupersessionReport{}, fixture.options())
	require.ErrorContains(t, err, "fixture report failure")
	require.Equal(t, "false", fixture.scalar(`SELECT EXISTS(SELECT FROM pg_namespace WHERE nspname='pgjobdb_supersession')`))
	var staged bytes.Buffer
	installed, err := projects.EnableSupersession(admin, fixture.db, &staged, fixture.options())
	require.NoError(t, err)
	require.Contains(t, staged.String(), `"committed": false`)
	again, err := projects.EnableSupersession(admin, fixture.db, io.Discard, fixture.options())
	require.NoError(t, err)
	require.Equal(t, installed, again)
	require.Equal(t, base, schedulerSnapshot(t, fixture.ctx, fixture.db))
	fixture.reopen()
	for _, alter := range []string{
		`DELETE FROM pgjobdb_supersession.installation`,
		`ALTER TABLE pgjobdb_supersession.handoffs DISABLE TRIGGER project_admission_row`,
		`CREATE FUNCTION pgjobdb_supersession.unexpected() RETURNS int LANGUAGE sql AS 'SELECT 1'`,
		`ALTER TABLE pgjobdb_supersession.links SET UNLOGGED`,
		`CREATE INDEX unexpected_index ON pgjobdb_supersession.links (successor_id)`,
		`UPDATE pgjobdb_supersession.installation SET binding='altered'`,
		`GRANT USAGE ON SCHEMA pgjobdb_supersession TO PUBLIC`,
	} {
		t.Run(strings.Fields(alter)[0]+"_"+strings.Fields(alter)[2], func(t *testing.T) {
			fixture.exec(alter)
			_, err := pgruntime.OpenDSN(fixture.ctx, fixture.servingDSN, fixture.config)
			require.ErrorContains(t, err, "supersession")
			_, err = projects.EnableSupersession(admin, fixture.db, io.Discard, fixture.options())
			require.Error(t, err)
			fixture.exec(`DROP SCHEMA pgjobdb_supersession CASCADE`)
			_, err = projects.EnableSupersession(admin, fixture.db, io.Discard, fixture.options())
			require.NoError(t, err)
		})
	}
}

func TestSupersessionServingRole(t *testing.T) {
	t.Run("fresh_provisioning_rolls_back", func(t *testing.T) {
		ctx := projectfixture.Context(celltest.Context(context.Background()))
		dsn := databaseDSNFactory(t, os.Getenv("PGJOBDB_SUPERSESSION_TEST_DSN"), nil)(t)
		operator, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, operator.Close()) })
		role, _, _ := projectfixture.ServingLogin(t, operator, dsn)
		_, err = operator.Exec(`GRANT pg_write_all_data TO ` + pq.QuoteIdentifier(role))
		require.NoError(t, err)
		var report bytes.Buffer
		_, err = projects.InitializeWithOptions(ctx, operator, projectfixture.Participants, &report, projects.SupersessionOptions{RuntimeRole: role})
		require.ErrorContains(t, err, "supersession storage privileges")
		require.Empty(t, report.String())
		var installed, baseGranted bool
		require.NoError(t, operator.QueryRow(`SELECT to_regclass('pgjobdb.project_installation') IS NOT NULL OR to_regnamespace('pgjobdb_supersession') IS NOT NULL,
		 (SELECT pg_get_userbyid(relowner)=$1 FROM pg_class WHERE oid='public.jobdb_chapter_stories'::regclass)`, role).Scan(&installed, &baseGranted))
		require.False(t, installed)
		require.False(t, baseGranted)
	})
	t.Run("owner_rejected", func(t *testing.T) {
		ctx := projectfixture.Context(celltest.Context(context.Background()))
		dsn := databaseDSNFactory(t, os.Getenv("PGJOBDB_SUPERSESSION_TEST_DSN"), nil)(t)
		bootstrap, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, bootstrap.Close()) })
		owner, ownerDSN, _ := projectfixture.ServingLogin(t, bootstrap, dsn)
		servingRole, servingDSN, _ := projectfixture.ServingLogin(t, bootstrap, dsn)
		var name string
		require.NoError(t, bootstrap.QueryRow(`SELECT current_database()`).Scan(&name))
		_, err = bootstrap.Exec(`ALTER DATABASE ` + pq.QuoteIdentifier(name) + ` OWNER TO ` + pq.QuoteIdentifier(owner))
		require.NoError(t, err)
		_, err = bootstrap.Exec(`GRANT ` + pq.QuoteIdentifier(servingRole) + ` TO ` + pq.QuoteIdentifier(owner))
		require.NoError(t, err)
		operator, err := sql.Open("postgres", ownerDSN)
		require.NoError(t, err)
		defer operator.Close()
		var superuser bool
		require.NoError(t, operator.QueryRow(`SELECT rolsuper FROM pg_roles WHERE rolname=current_user`).Scan(&superuser))
		require.False(t, superuser)
		_, err = projects.InitializeWithOptions(ctx, operator, projectfixture.Participants, io.Discard, projects.SupersessionOptions{RuntimeRole: servingRole})
		require.NoError(t, err)
		require.NoError(t, projects.Verify(ctx, operator))
		_, err = projects.EnableSupersession(ctx, operator, io.Discard, projects.SupersessionOptions{})
		require.NoError(t, err)
		_, err = projects.EnableSupersession(ctx, operator, io.Discard, projects.SupersessionOptions{RuntimeRole: owner})
		require.ErrorContains(t, err, "supersession storage privileges")
		backend, err := pgruntime.NewSQLDB(ctx, operator, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
		require.ErrorContains(t, err, "supersession storage privileges")
		require.Nil(t, backend)
		backend, err = pgruntime.OpenDSN(ctx, servingDSN, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
		require.NoError(t, err)
		defer backend.Close(ctx)
		require.True(t, backend.SupportsJobSupersession())
	})
	t.Run("restricted_login", testSupersessionRestrictedLogin)
}

func testSupersessionRestrictedLogin(t *testing.T) {
	fixture := newSupersessionFixture(t)
	writer, err := sql.Open("postgres", fixture.servingDSN)
	require.NoError(t, err)
	defer writer.Close()
	backend, err := pgruntime.NewSQLDB(fixture.ctx, writer, fixture.config)
	require.NoError(t, err)
	defer backend.Close(fixture.ctx)
	client, _ := (&supersessionFixture{t: t, runtime: backend}).httpClient("", false, false)
	_, err = client.SubmitJob(fixture.ctx, supersessionRequest("writer-old", ""))
	require.NoError(t, err)
	handle, err := client.SubmitJob(fixture.ctx, supersessionRequest("writer-new", "writer-old"))
	require.NoError(t, err)
	require.Equal(t, jobdb.SupersedeCancelled, handle.SupersedeOutcome.Status)
	for _, statement := range []string{
		`UPDATE pgjobdb_supersession.installation SET binding=''`,
		`ALTER TABLE pgjobdb_supersession.handoffs DISABLE TRIGGER project_admission_row`,
		`TRUNCATE pgjobdb_supersession.links`,
		`CREATE TABLE pgjobdb_supersession.unexpected (id int)`,
	} {
		_, err := writer.ExecContext(fixture.ctx, statement)
		require.Error(t, err)
	}
	_, err = fixture.db.ExecContext(fixture.ctx, `TRUNCATE pgjobdb_supersession.links`)
	require.Error(t, err, "owner is also subject to the truncate guard")
	role := pq.QuoteIdentifier(fixture.servingRole)
	for _, test := range []struct{ name, grant, revoke string }{
		{"inherited_marker_writer", `GRANT pg_write_all_data TO ` + role, `REVOKE pg_write_all_data FROM ` + role},
		{"role_switch_marker_writer", `GRANT pg_write_all_data TO ` + role + ` WITH INHERIT FALSE`, `REVOKE pg_write_all_data FROM ` + role},
		{"guard_override", `GRANT SET ON PARAMETER session_replication_role TO ` + role, `REVOKE SET ON PARAMETER session_replication_role FROM ` + role},
		{"role_admin", `ALTER ROLE ` + role + ` CREATEROLE`, `ALTER ROLE ` + role + ` NOCREATEROLE`},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture.exec(test.grant)
			t.Cleanup(func() { fixture.exec(test.revoke) })
			require.NoError(t, projects.Verify(fixture.ctx, fixture.db), "role changes do not alter the structural certificate")
			_, err := pgruntime.OpenDSN(fixture.ctx, fixture.servingDSN, fixture.config)
			require.ErrorContains(t, err, "supersession storage privileges")
		})
	}
	t.Run("privileged_login_with_set_role", func(t *testing.T) {
		uri, err := url.Parse(fixture.dsn)
		require.NoError(t, err)
		query := uri.Query()
		query.Set("options", "-c role="+fixture.servingRole)
		uri.RawQuery = query.Encode()
		_, err = pgruntime.OpenDSN(fixture.ctx, uri.String(), fixture.config)
		require.ErrorContains(t, err, "supersession storage privileges")
	})
	t.Run("privileged_login_with_session_authorization", func(t *testing.T) {
		pool, err := sql.Open("postgres", fixture.dsn)
		require.NoError(t, err)
		defer pool.Close()
		pool.SetMaxOpenConns(1)
		_, err = pool.Exec(`SET SESSION AUTHORIZATION ` + role)
		require.NoError(t, err)
		var current, session string
		require.NoError(t, pool.QueryRow(`SELECT current_user,session_user`).Scan(&current, &session))
		require.Equal(t, fixture.servingRole, current)
		require.Equal(t, fixture.servingRole, session)
		_, err = pgruntime.NewSQLDB(fixture.ctx, pool, fixture.config)
		require.ErrorContains(t, err, "supersession storage privileges")
	})
	fixture.exec(`REVOKE SELECT ON pgjobdb_supersession.installation FROM ` + role)
	_, err = pgruntime.NewSQLDB(fixture.ctx, writer, fixture.config)
	require.ErrorContains(t, err, "verify supersession storage")
}

func TestPostgresSupersessionLinkedCancellation(t *testing.T) {
	fixture := newSupersessionFixture(t)
	client, _ := fixture.httpClient("", false, false)
	submit := func(id string) jobdb.JobKey {
		t.Helper()
		request := supersessionRequest(id, "")
		request.Job.Data = jobdb.NewTaskDataOrPanic(id, jobdb.NewArtifactFromBytes("producer.txt", []byte(id)))
		handle, err := client.SubmitJob(fixture.ctx, request)
		require.NoError(t, err)
		return handle.JobKey
	}
	old, next, other := submit("old"), submit("next"), submit("other")
	limited, _ := fixture.httpClient(next.JobId, false, false)
	request := jobdb.CancelJobRequest{JobKey: old, Superseded: next.JobId}
	require.ErrorIs(t, limited.CancelJob(fixture.ctx, request), jobdb.ErrJobNotFound)
	require.NoError(t, client.CancelJob(fixture.ctx, request))
	require.NoError(t, client.CancelJob(fixture.ctx, request))
	for _, key := range []jobdb.JobKey{old, next} {
		chapter, err := client.GetChapter(fixture.ctx, jobdb.ChapterRef{JobKey: key})
		require.NoError(t, err)
		require.Len(t, chapter.Artifacts, 1)
		artifact, err := client.OpenArtifact(fixture.ctx, jobdb.ArtifactRef{JobKey: key, Name: "producer.txt", Digest: chapter.Artifacts[0].Digest})
		require.NoError(t, err)
		stream, err := artifact.Open()
		require.NoError(t, err)
		content, err := io.ReadAll(stream)
		require.NoError(t, err)
		require.NoError(t, stream.Close())
		require.Equal(t, key.JobId, string(content))
	}
	for _, pair := range []struct {
		client *remote.Runtime
		link   string
	}{{client, next.JobId}, {limited, ""}} {
		page, err := pair.client.ListJobs(fixture.ctx, jobdb.ListJobsRequest{TenantIds: []string{"c2"}, JobKeys: []jobdb.JobKey{old}})
		require.NoError(t, err)
		require.Len(t, page.Jobs, 1)
		require.Equal(t, pair.link, page.Jobs[0].Superseded)
	}
	last, err := client.SubmitJob(fixture.ctx, supersessionRequest("competing", old.JobId))
	require.NoError(t, err)
	require.Equal(t, jobdb.SupersedeAlreadyFinished, last.SupersedeOutcome.Status)
	require.Equal(t, next.JobId, fixture.scalar(`SELECT successor_id FROM pgjobdb_supersession.links WHERE predecessor_id='old'`))
	_, err = pgjobdb.DeleteJobs(fixture.ctx, fixture.db, pgjobdb.DeleteJobsRequest{TenantID: "c2", JobIDs: []pgjobdb.JobID{pgjobdb.JobID(next.JobId)}})
	require.NoError(t, err)
	detail, err := client.GetJob(fixture.ctx, old)
	require.NoError(t, err)
	require.Empty(t, detail.Superseded)
	require.ErrorIs(t, client.CancelJob(fixture.ctx, jobdb.CancelJobRequest{JobKey: other, Superseded: next.JobId}), jobdb.ErrJobNotFound)
}

func TestPostgresSupersessionConcurrentWriters(t *testing.T) {
	fixture := newSupersessionFixture(t)
	client, _ := fixture.httpClient("", false, false)
	submit := func(id string) jobdb.JobKey {
		t.Helper()
		handle, err := client.SubmitJob(fixture.ctx, supersessionRequest(id, ""))
		require.NoError(t, err)
		return handle.JobKey
	}
	t.Run("equivalent_and_competing", func(t *testing.T) {
		old := submit("race-predecessor")
		start := make(chan struct{})
		var workers sync.WaitGroup
		type outcome struct {
			handle jobdb.JobHandle
			err    error
		}
		outcomes := make(chan outcome, 3)
		for _, id := range []string{"race-first", "race-first", "race-second"} {
			workers.Go(func() {
				<-start
				handle, err := client.SubmitJob(fixture.ctx, supersessionRequest(id, old.JobId))
				outcomes <- outcome{handle, err}
			})
		}
		close(start)
		workers.Wait()
		close(outcomes)
		byJob := make(map[jobdb.JobKey]jobdb.SupersedeStatus)
		for result := range outcomes {
			require.NoError(t, result.err)
			require.NotNil(t, result.handle.SupersedeOutcome)
			if previous, ok := byJob[result.handle.JobKey]; ok {
				require.Equal(t, previous, result.handle.SupersedeOutcome.Status)
			}
			byJob[result.handle.JobKey] = result.handle.SupersedeOutcome.Status
		}
		require.Len(t, byJob, 2)
		require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.handoffs WHERE predecessor_id=$1 AND outcome='cancelled'`, old.JobId))
		require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.handoffs WHERE predecessor_id=$1 AND outcome='already_finished'`, old.JobId))
	})
	for _, change := range []string{"complete", "hide"} {
		t.Run(change, func(t *testing.T) {
			old, next := submit(change+"-old"), submit(change+"-next")
			tx, err := fixture.db.BeginTx(fixture.ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = tx.ExecContext(fixture.ctx, `SELECT pgjobdb._goal_lock('c2')`)
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(fixture.ctx, 10*time.Second)
			defer cancel()
			finished := make(chan error, 1)
			go func() { finished <- client.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: old, Superseded: next.JobId}) }()
			require.Eventually(t, func() bool {
				var waiting bool
				err := fixture.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity WHERE datname=current_database()
					AND wait_event='advisory' AND query LIKE 'SELECT pgjobdb._goal_lock%')`).Scan(&waiting)
				return err == nil && waiting
			}, 5*time.Second, 20*time.Millisecond)
			if change == "complete" {
				err = pgjobdb.CompleteUnheldJob(ctx, tx, "c2", pgjobdb.JobID(old.JobId), "winner", pgjobdb.Completion{Status: pgjobdb.CompletionSuccess})
			} else {
				_, err = pgjobdb.DeleteJobs(ctx, tx, pgjobdb.DeleteJobsRequest{TenantID: "c2", JobIDs: []pgjobdb.JobID{pgjobdb.JobID(next.JobId)}})
			}
			require.NoError(t, err)
			require.NoError(t, tx.Commit())
			if change == "complete" {
				require.NoError(t, <-finished)
				require.Equal(t, "success", fixture.scalar(`SELECT completion_status FROM pgjobdb.jobs_archive WHERE job_id=$1`, old.JobId))
			} else {
				require.ErrorIs(t, <-finished, jobdb.ErrJobNotFound)
				require.Equal(t, "1", fixture.scalar(`SELECT count(*) FROM pgjobdb.jobs WHERE job_id=$1`, old.JobId))
			}
			require.Equal(t, "0", fixture.scalar(`SELECT count(*) FROM pgjobdb_supersession.links WHERE predecessor_id=$1`, old.JobId))
		})
	}
}

func TestSupersessionFormat18Compatibility(t *testing.T) {
	newDatabase := databaseDSNFactory(t, os.Getenv("PGJOBDB_SUPERSESSION_TEST_DSN"), nil)
	binaries := map[string]string{}
	for _, version := range []string{"17", "18"} {
		path := os.Getenv("PGJOBDB_TEST_FORMAT" + version + "_FIXTURE")
		if path == "" {
			_, source, _, ok := runtime.Caller(0)
			require.True(t, ok)
			root := filepath.Clean(filepath.Join(filepath.Dir(source), "../../../.."))
			builder := filepath.Join(root, "pkg/pgjobdb/installer/testdata/build_format14_fixture.py")
			path = filepath.Join(t.TempDir(), "format"+version)
			command := exec.Command("python3", builder, path, version)
			command.Dir = root
			output, err := command.CombinedOutput()
			require.NoError(t, err, string(output))
			t.Log(string(output))
		}
		binaries[version] = path
	}
	for _, layout := range []string{"fresh", "frozen18", "migrated17"} {
		t.Run(layout, func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			admin := projectfixture.Context(ctx)
			dsn := newDatabase(t)
			db, err := sql.Open("postgres", dsn)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			artifacts := t.TempDir()
			config := pgruntime.Config{BlobStoreURI: "blobfs://" + artifacts, MaxInlineArtifactBytes: 1}
			if layout == "fresh" {
				role, servingDSN, _ := projectfixture.ServingLogin(t, db, dsn)
				options := projects.SupersessionOptions{RuntimeRole: role}
				_, err = projects.InitializeWithOptions(admin, db, projectfixture.Participants, io.Discard, options)
				require.NoError(t, err)
				backend, err := pgruntime.OpenDSN(ctx, servingDSN, config)
				require.NoError(t, err)
				defer backend.Close(ctx)
				require.True(t, backend.SupportsJobSupersession())
				created, err := projects.NewControl(db, nil).CreateProject(admin, jobdb.CreateProjectRequest{Name: "fresh", RequestID: "fresh"})
				require.NoError(t, err)
				_, err = backend.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: created.Project.ID, Name: "test", Repo: "example.test/test"})
				require.NoError(t, err)
				request := supersessionRequest("fresh-worker", "")
				request.Job.TenantId = created.Project.ID
				job, err := backend.SubmitJob(ctx, request)
				require.NoError(t, err)
				route := jobdb.Route{JobType: request.Job.JobType}
				lease, err := backend.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: job.JobKey, WorkerID: "fresh-worker", Routes: []jobdb.Route{route}, LeaseDuration: time.Minute})
				require.NoError(t, err)
				require.NotNil(t, lease)
				require.NoError(t, backend.RescheduleJobWithLeaseByID(ctx, job.JobKey, lease.LeaseID(), "fresh-worker", jobdb.RescheduleExecutionRequest{NextRoute: route}))
				return
			}
			runFrozen := func(version, test string) {
				t.Helper()
				cmd := exec.Command(binaries[version], "-test.v", "-test.run=^"+test+"$")
				cmd.Env = append(os.Environ(), "FIXTURE_DSN="+dsn, "FIXTURE_ARTIFACT_STORE="+artifacts)
				output, err := cmd.CombinedOutput()
				t.Log(string(output))
				require.NoError(t, err)
				require.Contains(t, string(output), "--- PASS: "+test)
			}
			if layout == "frozen18" {
				runFrozen("18", "TestSeedFrozenSupersessionFixture")
			} else {
				runFrozen("17", "TestSeedFrozenSupersessionFixture")
				runFrozen("18", "TestMigrateFrozenSupersessionFixture")
			}
			readAll := func() map[string]string {
				t.Helper()
				snapshot := schedulerSnapshot(t, ctx, db)
				for _, table := range []string{"jobdb_project_catalog", "jobdb_chapter_stories", "jobdb_chapter_chapters", "jobdb_chapter_artifacts"} {
					var value string
					require.NoError(t, db.QueryRowContext(ctx, `SELECT jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text)::text FROM public.`+table+` r`).Scan(&value))
					snapshot[table] = value
				}
				return snapshot
			}
			before := readAll()
			backend, err := pgruntime.NewSQLDB(ctx, db, config)
			require.NoError(t, err)
			require.False(t, backend.SupportsJobSupersession())
			require.NoError(t, backend.Close(ctx))
			role, servingDSN, grantBase := projectfixture.ServingLogin(t, db, dsn)
			options := projects.SupersessionOptions{RuntimeRole: role}
			installed, err := projects.EnableSupersession(admin, db, io.Discard, options)
			require.NoError(t, err)
			retried, err := projects.EnableSupersession(admin, db, io.Discard, options)
			require.NoError(t, err)
			require.Equal(t, installed, retried)
			require.Equal(t, before, readAll())
			require.NoError(t, (installer.Installer{DB: db}).Verify(ctx))
			inventory, err := projects.Inspect(ctx, db, projectfixture.Participants)
			require.NoError(t, err)
			require.NotEmpty(t, inventory.SupersessionSHA256)
			grantBase()
			backend, err = pgruntime.OpenDSN(ctx, servingDSN, config)
			require.NoError(t, err)
			defer backend.Close(ctx)
			require.True(t, backend.SupportsJobSupersession())
			key := jobdb.JobKey{TenantId: "c2", JobId: "historical-source"}
			chapter, err := backend.GetChapter(ctx, jobdb.ChapterRef{JobKey: key})
			require.NoError(t, err)
			require.Len(t, chapter.Artifacts, 1)
			reader, err := backend.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Name: "seed.bin", Digest: chapter.Artifacts[0].Digest})
			require.NoError(t, err)
			stream, err := reader.Open()
			require.NoError(t, err)
			defer stream.Close()
			content, err := io.ReadAll(stream)
			require.NoError(t, err)
			require.Equal(t, []byte{0, 1, 127, 255}, content)
			client, _ := (&supersessionFixture{t: t, runtime: backend}).httpClient("", false, false)
			request := supersessionRequest("first-after-enablement", "historical-predecessor")
			handle, err := client.SubmitJob(ctx, request)
			require.NoError(t, err)
			require.Equal(t, jobdb.SupersedeCancelled, handle.SupersedeOutcome.Status)
		})
	}
}

type failingSupersessionReport struct{}

func (failingSupersessionReport) Write([]byte) (int, error) {
	return 0, errors.New("fixture report failure")
}
