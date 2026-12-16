package integration_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/workhint"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type readyWorkDatabase struct {
	db      *sql.DB
	serving string
	config  pgruntime.Config
}

func prepareReadyWorkDatabase(t *testing.T, dsn string, linked bool) readyWorkDatabase {
	t.Helper()
	ctx := celltest.Context(t.Context())
	db := format18DB(t, dsn)
	role, serving, grantBase := projectfixture.ServingLogin(t, db, dsn)
	if linked {
		require.NoError(t, projectfixture.PrepareWithSupersession(ctx, db, projects.SupersessionOptions{RuntimeRole: role}))
	} else {
		require.NoError(t, projectfixture.Prepare(ctx, db))
	}
	grantBase()
	uri, err := url.Parse(serving)
	require.NoError(t, err)
	options := uri.Query()
	options.Set("application_name", "ready-work-check")
	uri.RawQuery = options.Encode()
	return readyWorkDatabase{db, uri.String(), pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()}}
}

func readyWorkSubmit(t *testing.T, runtime *pgruntime.Runtime, ctx context.Context, id, route string, available *time.Time, deps ...jobdb.Dependency) jobdb.JobKey {
	t.Helper()
	handle, err := runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "c2", JobID: id, JobType: route, Cell: "test", CellRepo: "example.test/test", Data: runtimetest.NumberTaskData(1),
		AvailableAt: available, Dependencies: deps,
	}})
	require.NoError(t, err)
	return handle.JobKey
}

func readyWorkClaim(t *testing.T, runtime *pgruntime.Runtime, ctx context.Context, key jobdb.JobKey, route string) jobdb.ExecutionLease {
	t.Helper()
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "setup", Routes: []jobdb.Route{{JobType: route}}})
	require.NoError(t, err)
	require.NotNil(t, lease)
	return lease
}

func readyWorkComplete(t *testing.T, lease jobdb.ExecutionLease, ctx context.Context) {
	t.Helper()
	require.NoError(t, lease.Complete(ctx, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &jobdb.Chapter{
		Ordinal: 1, TaskType: lease.Route().JobType, CreatedAt: time.Now().UTC(),
		Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`1`)}}},
	}}))
}

type readyWorkResult struct {
	leases []jobdb.ExecutionLease
	err    error
	at     time.Time
}

func parkReadyWork(t *testing.T, db *sql.DB, runtime *pgruntime.Runtime, ctx context.Context, route string) <-chan readyWorkResult {
	t.Helper()
	started := time.Now()
	until := started.Add(8 * time.Second)
	response := make(chan readyWorkResult, 1)
	waitCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	go func() {
		leases, err := runtime.PollWork(waitCtx, jobdb.PollWorkRequest{TenantId: "c2", WorkerID: "waiting", Routes: []jobdb.Route{{JobType: route}}, LongPollUntil: &until})
		response <- readyWorkResult{leases, err, time.Now()}
	}()
	require.Eventually(t, func() bool {
		var idle bool
		err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_stat_activity
		 WHERE datname=current_database() AND application_name='ready-work-check' AND state='idle'
		 AND query_start >= $1 AND query LIKE 'SELECT * FROM pgjobdb.get_native_work(%')`, started).Scan(&idle)
		return err == nil && idle
	}, 2*time.Second, 5*time.Millisecond, "wait for the empty native work probe")
	t.Logf("park route=%s observed=%s", route, time.Now().UTC().Format(time.RFC3339Nano))
	return response
}

func assertReadyWork(t *testing.T, pending <-chan readyWorkResult, key jobdb.JobKey, committed time.Time, max time.Duration) {
	t.Helper()
	select {
	case got := <-pending:
		require.NoError(t, got.err)
		require.Len(t, got.leases, 1)
		require.Equal(t, key, got.leases[0].Job().JobKey)
		t.Logf("mutation returned=%s result=%s delta=%s", committed.UTC().Format(time.RFC3339Nano), got.at.UTC().Format(time.RFC3339Nano), got.at.Sub(committed))
	case <-time.After(max):
		t.Fatal("no acquisition within", max)
	}
}

func TestPostgresReadyWorkArrayLookup(t *testing.T) {
	newDSN := databaseDSNFactory(t, os.Getenv("PGJOBDB_READY_WORK_TEST_DSN"), nil)
	for _, retained := range []bool{false, true} {
		for _, miss := range []bool{false, true} {
			t.Run(fmt.Sprintf("retained_%t/miss_%t", retained, miss), func(t *testing.T) {
				ctx := celltest.Context(t.Context())
				fixture := prepareReadyWorkDatabase(t, newDSN(t), false)
				runtime, err := pgruntime.OpenDSN(ctx, fixture.serving, fixture.config)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, runtime.Close(context.Background())) })
				_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: "test", Repo: "example.test/test"})
				require.NoError(t, err)
				if miss {
					future := time.Now().Add(time.Hour)
					for index := 0; index < 64; index++ {
						readyWorkSubmit(t, runtime, ctx, fmt.Sprintf("background-%02d", index), "later", &future)
					}
				}
				predecessor := readyWorkSubmit(t, runtime, ctx, "predecessor", "produce", nil)
				dependent := readyWorkSubmit(t, runtime, ctx, "dependent", "later", nil)
				writeWait := func() {
					lease := readyWorkClaim(t, runtime, ctx, dependent, "later")
					deadline := time.Now().Add(time.Hour)
					require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{
						NextRoute: jobdb.Route{JobType: "later"}, WaitForJobIDs: []string{predecessor.JobId}, WaitUntil: &deadline,
					}))
				}
				if retained {
					writeWait()
				}
				require.NoError(t, runtime.Close(ctx))
				runtime, err = pgruntime.OpenDSN(ctx, fixture.serving, fixture.config)
				require.NoError(t, err)
				if !retained {
					writeWait()
				}
				lease := readyWorkClaim(t, runtime, ctx, predecessor, "produce")
				pending := parkReadyWork(t, fixture.db, runtime, ctx, "later")
				readyWorkComplete(t, lease, ctx)
				committed := time.Now()
				if miss {
					select {
					case got := <-pending:
						t.Fatalf("unexpected prompt result despite lookup miss: %+v", got)
					case <-time.After(750 * time.Millisecond):
					}
					assertReadyWork(t, pending, dependent, committed, 6*time.Second)
					return
				}
				assertReadyWork(t, pending, dependent, committed, 250*time.Millisecond)
			})
		}
	}
}

func TestPostgresReadyWorkTerminalPaths(t *testing.T) {
	newDSN := databaseDSNFactory(t, os.Getenv("PGJOBDB_READY_WORK_TEST_DSN"), nil)
	for _, path := range []string{"plain-cancel", "linked-cancel", "bounded-delete"} {
		t.Run(path, func(t *testing.T) {
			ctx := celltest.Context(t.Context())
			fixture := prepareReadyWorkDatabase(t, newDSN(t), path == "linked-cancel")
			runtime, err := pgruntime.OpenDSN(ctx, fixture.serving, fixture.config)
			require.NoError(t, err)
			defer runtime.Close(context.Background())
			_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: "test", Repo: "example.test/test"})
			require.NoError(t, err)
			first := readyWorkSubmit(t, runtime, ctx, "first", "producer", nil)
			last := readyWorkSubmit(t, runtime, ctx, "last", "producer", nil)
			replacement := readyWorkSubmit(t, runtime, ctx, "replacement", "producer", nil)
			dependent := readyWorkSubmit(t, runtime, ctx, "dependent", "consumer", nil,
				jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: first.JobId}, Condition: jobdb.JobPrereqComplete},
				jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: last.JobId}, Condition: jobdb.JobPrereqComplete})
			lease := readyWorkClaim(t, runtime, ctx, first, "producer")
			pending := parkReadyWork(t, fixture.db, runtime, ctx, "consumer")
			readyWorkComplete(t, lease, ctx)
			if path == "bounded-delete" {
				result, err := runtime.DeleteJobs(ctx, jobdb.DeleteJobsRequest{TenantID: "c2", JobIDs: []string{last.JobId}, DryRun: true})
				require.NoError(t, err)
				require.EqualValues(t, 0, result.DeletedCount)
			}
			select {
			case got := <-pending:
				t.Fatalf("partial settlement or dry run produced work: %+v", got)
			case <-time.After(100 * time.Millisecond):
			}
			switch path {
			case "bounded-delete":
				result, err := runtime.DeleteJobs(ctx, jobdb.DeleteJobsRequest{TenantID: "c2", JobIDs: []string{last.JobId}})
				require.NoError(t, err)
				require.EqualValues(t, 1, result.DeletedCount)
			case "linked-cancel":
				allow := func(context.Context, jobdb.JobKey) error { return nil }
				authorized := jobdb.WithJobReadAuthorizer(jobdb.WithJobCancellationAuthorizer(ctx, allow), allow)
				require.NoError(t, runtime.CancelJob(authorized, jobdb.CancelJobRequest{JobKey: last, Superseded: replacement.JobId}))
			default:
				require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: last}))
			}
			assertReadyWork(t, pending, dependent, time.Now(), 250*time.Millisecond)
		})
	}
}

type submitCommitGate struct {
	entered chan struct{}
	commit  chan bool
}

type gatedSubmitConnector struct {
	driver.Connector
	gates chan submitCommitGate
}

func (connector gatedSubmitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := connector.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &gatedSubmitConn{Conn: conn, gates: connector.gates}, nil
}

type gatedSubmitConn struct {
	driver.Conn
	gates     chan submitCommitGate
	published bool
}

func (conn *gatedSubmitConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	conn.published = false
	tx, err := conn.Conn.(driver.ConnBeginTx).BeginTx(ctx, options)
	return gatedSubmitTx{Tx: tx, conn: conn}, err
}

func (conn *gatedSubmitConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "FROM pgjobdb.submit_native_job(") {
		conn.published = true
	}
	return conn.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func (conn *gatedSubmitConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return conn.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
}

type gatedSubmitTx struct {
	driver.Tx
	conn *gatedSubmitConn
}

var errForcedSubmitRollback = errors.New("forced rollback at submit commit boundary")

func (tx gatedSubmitTx) Commit() error {
	if tx.conn.published {
		select {
		case gate := <-tx.conn.gates:
			close(gate.entered)
			if !<-gate.commit {
				return errors.Join(errForcedSubmitRollback, tx.Tx.Rollback())
			}
		default:
		}
	}
	return tx.Tx.Commit()
}

func TestPostgresReadyWorkSubmitCommitOrdering(t *testing.T) {
	ctx := celltest.Context(t.Context())
	dsn := databaseDSNFactory(t, os.Getenv("PGJOBDB_READY_WORK_TEST_DSN"), nil)(t)
	fixture := prepareReadyWorkDatabase(t, dsn, false)
	runtime, err := pgruntime.OpenDSN(ctx, fixture.serving, fixture.config)
	require.NoError(t, err)
	defer runtime.Close(context.Background())
	_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	connector, err := pq.NewConnector(fixture.serving)
	require.NoError(t, err)
	gates := make(chan submitCommitGate, 1)
	serving := sql.OpenDB(gatedSubmitConnector{Connector: connector, gates: gates})
	defer serving.Close()
	source := &workhint.Source{}
	t.Cleanup(source.Close)
	writeCtx := workhint.WithSource(ctx, source)
	route := jobdb.Route{JobType: "body"}
	hints := source.SubscribeRoutes(ctx, []string{"c2"}, []jobdb.Route{route})
	input := pgjobdb.SubmitJobRequest{TenantID: "c2", JobID: "commit", JobType: "body", Cell: "test", CellRepo: "example.test/test", WorkerID: "submitter"}
	for _, commit := range []bool{false, true} {
		gate := submitCommitGate{entered: make(chan struct{}), commit: make(chan bool, 1)}
		defer close(gate.commit)
		gates <- gate
		finished := make(chan error, 1)
		go func() {
			_, err := pgjobdb.SubmitJob(writeCtx, serving, input)
			finished <- err
		}()
		select {
		case <-gate.entered:
		case err := <-finished:
			t.Fatalf("write ended before commit gate: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("write did not reach the commit gate")
		}
		var visible bool
		require.NoError(t, fixture.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pgjobdb.jobs WHERE tenant_id='c2' AND job_id='commit')`).Scan(&visible))
		require.False(t, visible)
		require.Empty(t, hints, "the writer has not committed")
		gate.commit <- commit
		select {
		case err := <-finished:
			if commit {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errForcedSubmitRollback)
				require.Empty(t, hints, "the rejected commit must not emit a hint")
			}
		case <-time.After(time.Second):
			t.Fatal("writer did not finish at the commit gate")
		}
	}
	select {
	case hint := <-hints:
		require.Equal(t, route, hint.Route)
		require.Equal(t, "c2", hint.TenantID)
	default:
		t.Fatal("no hint after the successful commit")
	}
	replayed, err := pgjobdb.SubmitJob(writeCtx, serving, input)
	require.NoError(t, err)
	require.False(t, replayed.Created)
	require.Empty(t, hints, "an idempotent write must not wake")
}

func assertRetainedReadyWork(test testing.TB, ctx context.Context, db *sql.DB, linked bool) {
	test.Helper()
	var acquired, renewed, pending int
	var payload []byte
	var supersessionReceipt bool
	require.NoError(test, db.QueryRowContext(ctx, `SELECT payload,
  (SELECT count(*) FROM pgjobdb.lease_events WHERE tenant_id='c2' AND job_id='retained-parent' AND event_type='lease_acquired'),
  (SELECT count(*) FROM pgjobdb.lease_events WHERE tenant_id='c2' AND job_id='retained-parent' AND event_type='lease_renewed'),
  (SELECT count(*) FROM pgjobdb.dependency_waits WHERE tenant_id='c2' AND job_id='retained-waiter' AND state='PENDING'),
  to_regclass('pgjobdb_supersession.installation') IS NOT NULL FROM pgjobdb.project_installation`).Scan(
		&payload, &acquired, &renewed, &pending, &supersessionReceipt))
	var receipt projects.Receipt
	require.NoError(test, json.Unmarshal(payload, &receipt))
	require.Equal(test, 18, receipt.SchedulerFormat)
	require.NotEmpty(test, receipt.Structure)
	require.Equal(test, linked, supersessionReceipt)
	if linked {
		var binding, contract string
		require.NoError(test, db.QueryRowContext(ctx, `SELECT binding,contract FROM pgjobdb_supersession.installation`).Scan(&binding, &contract))
		require.NotEmpty(test, binding)
		require.NotEmpty(test, contract)
	}
	require.Equal(test, 1, acquired)
	require.Equal(test, 1, renewed)
	require.Equal(test, 1, pending)
}

func reopenRetainedReadyWork(test testing.TB, ctx context.Context, db *sql.DB, dsn, serving, role, composition, artifacts, seed string) *pgruntime.Runtime {
	test.Helper()
	command := exec.CommandContext(ctx, seed, "-test.run=^TestSeedReadyWorkFormat18$", "-test.v", "-test.timeout=90s")
	command.Env = append(os.Environ(), "FIXTURE_OPERATOR_DSN="+dsn, "FIXTURE_SERVING_DSN="+serving,
		"FIXTURE_SERVING_ROLE="+role, "FIXTURE_LAYOUT="+composition, "FIXTURE_ARTIFACTS="+artifacts)
	output, err := command.CombinedOutput()
	require.NoError(test, err, "%s", output)
	require.Contains(test, string(output), "--- PASS: TestSeedReadyWorkFormat18")
	assertRetainedReadyWork(test, ctx, db, composition == "supersession")
	before := format18Snapshot(test, ctx, db, artifacts)
	config := pgruntime.Config{BlobStoreURI: "blobfs://" + artifacts}
	runtime, err := pgruntime.OpenDSN(ctx, serving, config)
	require.NoError(test, err)
	test.Cleanup(func() { require.NoError(test, runtime.Close(context.Background())) })
	require.Equal(test, before, format18Snapshot(test, ctx, db, artifacts))
	readFormat18Job(test, ctx, runtime, jobdb.JobKey{TenantId: "c2", JobId: "retained-finished"}, []byte{0, 1, 127, 255, 9, 32})
	return runtime
}

func TestPostgresReadyWorkPhaseAConformance(t *testing.T) {
	seed := os.Getenv("PGJOBDB_READY_WORK_FIXTURE")
	require.NotEmpty(t, seed, "verification must build the pinned format-18 fixture seeder")
	newDSN := databaseDSNFactory(t, os.Getenv("PGJOBDB_READY_WORK_TEST_DSN"), nil)
	for _, storage := range []string{"fresh", "existing"} {
		t.Run(storage, func(t *testing.T) {
			var harnesses []runtimetest.Harness
			for _, composition := range []string{"plain", "supersession"} {
				harnesses = append(harnesses, runtimetest.Harness{
					Name: composition, Capabilities: runtimetest.Capabilities{Leases: true, LongPoll: true},
					New: func(tb testing.TB) runtimetest.Fixture {
						ctx := celltest.Context(tb.Context())
						dsn := newDSN(tb)
						db, err := sql.Open("postgres", dsn)
						require.NoError(tb, err)
						tb.Cleanup(func() { require.NoError(tb, db.Close()) })
						role, serving, grantBase := projectfixture.ServingLogin(tb, db, dsn)
						linked := composition == "supersession"
						artifacts := tb.TempDir()
						var runtime *pgruntime.Runtime
						if storage == "existing" {
							runtime = reopenRetainedReadyWork(tb, ctx, db, dsn, serving, role, composition, artifacts, seed)
						} else {
							if linked {
								require.NoError(tb, projectfixture.PrepareWithSupersession(ctx, db, projects.SupersessionOptions{RuntimeRole: role}))
							} else {
								require.NoError(tb, projectfixture.Prepare(ctx, db))
							}
							grantBase()
							runtime, err = pgruntime.OpenDSN(ctx, serving, pgruntime.Config{BlobStoreURI: "blobfs://" + artifacts})
							require.NoError(tb, err)
							tb.Cleanup(func() { require.NoError(tb, runtime.Close(context.Background())) })
						}
						var format int
						require.NoError(tb, db.QueryRowContext(ctx, `SELECT format_version FROM pgjobdb.installation`).Scan(&format))
						require.Equal(tb, 18, format)
						require.Equal(tb, linked, runtime.SupportsJobSupersession())
						return runtimetest.Fixture{Runtime: runtime, WorkerTenantID: "c2", Cleanup: runtime.Close}
					},
				})
			}
			runtimetest.RunLongPollConformance(t, harnesses...)
		})
	}
}
