//go:build linux

package installer_test

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type rehearsalFence struct {
	epoch string
	lost  chan struct{}
	share func(context.Context) error
}

func (fence rehearsalFence) ExclusionLost() <-chan struct{} { return fence.lost }

func (fence rehearsalFence) Verify(ctx context.Context, epoch string) error {
	if fence.epoch != epoch {
		return os.ErrPermission
	}
	if fence.share != nil {
		return fence.share(ctx)
	}
	return nil
}

func prepareRehearsalShare(t *testing.T, ctx context.Context) (func(context.Context) error, func(), func(bool) error) {
	t.Helper()
	require.Zero(t, os.Geteuid(), "disposable POSIX fence requires separate operator and writer OS identities")
	share := os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")
	if share == "" {
		var err error
		share, err = os.MkdirTemp("/tmp", "pgjobdb-shared-denial-")
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(share)) })
	} else {
		require.NoError(t, os.MkdirAll(share, 0700))
	}
	artifact := filepath.Join(share, "artifact")
	contents := []byte{0, 1, 2, 127, 255}
	require.NoError(t, os.WriteFile(artifact, contents, 0666))
	require.NoError(t, os.Chown(artifact, 0, 1))
	require.NoError(t, os.Chown(share, 0, 1))
	require.NoError(t, os.Chmod(artifact, 0660))
	require.NoError(t, os.Chmod(share, 0770))
	asWriter := func(ctx context.Context, script string, args ...string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, "/bin/sh", append([]string{"-c", script, "unprivileged-writer"}, args...)...)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 1, Gid: 1, Groups: []uint32{}}}
		return cmd
	}
	old := asWriter(ctx, `exec 3>>"$1" || exit 2; printf 'ready\n'; read permit && printf unexpected >&3`, artifact)
	input, err := old.StdinPipe()
	require.NoError(t, err)
	output, err := old.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, old.Start())
	drained := false
	drain := func() {
		if !drained {
			require.NoError(t, old.Process.Kill())
			require.Error(t, old.Wait())
			_ = input.Close()
			_, err := fmt.Fprintln(input, "late-append")
			require.Error(t, err)
			drained = true
		}
	}
	t.Cleanup(drain)
	ready, err := bufio.NewReader(output).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "ready\n", ready)
	require.NoError(t, os.Chmod(share, 0555))
	require.NoError(t, os.Chmod(artifact, 0444))
	return func(ctx context.Context) error {
			if !drained {
				return fmt.Errorf("shared-store operation still holds an open descriptor")
			}
			for _, probe := range []struct{ script, path string }{
				{`printf unexpected >>"$1"`, artifact}, {`printf unexpected >"$1"`, filepath.Join(share, "new")},
				{`chmod ugo+w "$1"`, share},
			} {
				output, err := asWriter(ctx, probe.script, probe.path).CombinedOutput()
				if err == nil || (!bytes.Contains(output, []byte("Permission denied")) && !bytes.Contains(output, []byte("Operation not permitted"))) {
					return fmt.Errorf("shared-store direct writer denial not established: %s: %v", output, err)
				}
			}
			actual, err := os.ReadFile(artifact)
			if err != nil || !bytes.Equal(actual, contents) {
				return fmt.Errorf("shared-store artifact is not unchanged: %v", err)
			}
			return nil
		}, drain, func(open bool) error {
			if open {
				if err := os.Chmod(artifact, 0660); err != nil {
					return err
				}
				return os.Chmod(share, 0770)
			}
			if err := os.Chmod(share, 0555); err != nil {
				return err
			}
			return os.Chmod(artifact, 0444)
		}
}

func testOfflineRetirementCandidateFreeWait(t *testing.T) {
	dsn := os.Getenv("PGJOBDB_TEST_OFFLINE_CONTROL_DSN")
	require.NotEmpty(t, dsn)
	require.Equal(t, "1", os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_DENIAL"))
	share := os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")
	require.NotEmpty(t, share)
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
	defer cancel()
	control, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer control.Close()
	_, err = control.ExecContext(ctx, `CREATE ROLE retirement_refusal LOGIN NOSUPERUSER`)
	require.NoError(t, err)
	_, err = control.ExecContext(ctx, `CREATE DATABASE retirement_refusal`)
	require.NoError(t, err)
	_, err = control.ExecContext(ctx, `GRANT CREATE ON DATABASE retirement_refusal TO retirement_refusal`)
	require.NoError(t, err)
	connector, err := pq.NewConnector(dsn + " dbname=retirement_refusal user=retirement_refusal")
	require.NoError(t, err)
	pool := sql.OpenDB(connector)
	defer pool.Close()
	pool.SetMaxIdleConns(0)
	goal, inventory := prepareCandidateFreeWait(t, ctx, pool)
	const stateSQL = `SELECT i.format_version, to_regnamespace('pgjobdb_offline') IS NOT NULL,
	 jsonb_build_object('marker', to_jsonb(i),
	 'jobs',(SELECT jsonb_agg(to_jsonb(j) ORDER BY j.tenant_id,j.job_id) FROM pgjobdb.jobs j),
	 'facts',(SELECT jsonb_agg(to_jsonb(f) ORDER BY f.tenant_id,f.job_id) FROM pgjobdb.job_facts f),
	 'goals',(SELECT jsonb_agg(to_jsonb(g) ORDER BY g.tenant_id,g.goal_id) FROM pgjobdb.goals g),
	 'waits',(SELECT jsonb_agg(to_jsonb(w) ORDER BY w.tenant_id,w.job_id,w.wait_id) FROM pgjobdb.dependency_waits w),
	 'targets',(SELECT jsonb_agg(to_jsonb(d) ORDER BY d.tenant_id,d.job_id,d.wait_id,d.target_id) FROM pgjobdb.dependency_targets d))::text
	 FROM pgjobdb.installation i`
	var marker int
	var witness bool
	var baseline, refused, reopened string
	require.NoError(t, pool.QueryRowContext(ctx, stateSQL).Scan(&marker, &witness, &baseline))
	require.Equal(t, 9, marker)
	require.False(t, witness)
	writer, err := pool.Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	reader, err := pool.Conn(ctx)
	require.NoError(t, err)
	defer reader.Close()
	_, err = control.ExecContext(ctx, `ALTER DATABASE retirement_refusal ALLOW_CONNECTIONS false`)
	require.NoError(t, err)
	verifyShare, drainShare, setShare := prepareRehearsalShare(t, ctx)
	drainShare()
	broker := prepareRehearsalAdmission(t, ctx, control, "retirement_refusal", setShare, verifyShare)
	verifyDenial := func(ctx context.Context) error {
		if err := broker.closed(); err != nil {
			return err
		}
		conn, err := connector.Connect(ctx)
		if err == nil {
			_ = conn.Close()
			return fmt.Errorf("new PostgreSQL writer connected during refusal rehearsal")
		}
		var denied *pq.Error
		if !errors.As(err, &denied) || denied.Code != "55000" {
			return fmt.Errorf("PostgreSQL admission denial not verified: %w", err)
		}
		return verifyShare(ctx)
	}
	const epoch = "candidate-free-refusal"
	const recoveryPoint = "format-9-refusal-baseline"
	var report, retained, retired bytes.Buffer
	attempt := installer.OfflineRetirement{Epoch: epoch, RecoveryPoint: recoveryPoint, Writer: writer, Reader: reader,
		Fence: rehearsalFence{epoch, make(chan struct{}), verifyDenial}, Inventory: &report, Retained: &retained, Retired: &retired}
	result, err := attempt.Run(ctx)
	require.ErrorContains(t, err, "retirement blocked; resolve recorded work under the matching old runtime")
	require.Equal(t, inventory, result.Inventory)
	expectedReport, err := json.Marshal(struct {
		Epoch, RecoveryPoint string
		installer.RetirementInventory
	}{epoch, recoveryPoint, inventory})
	require.NoError(t, err)
	require.JSONEq(t, string(expectedReport), report.String())
	require.Empty(t, retained.Bytes())
	require.Empty(t, retired.Bytes())
	require.False(t, result.Retained.Committed)
	require.False(t, result.Retired.Committed)
	require.NoError(t, reader.QueryRowContext(ctx, stateSQL).Scan(&marker, &witness, &refused))
	require.Equal(t, 9, marker)
	require.False(t, witness)
	require.Equal(t, baseline, refused)
	t.Logf("Blocked format 9 (OID %d) wait legacy before retained installer; no staged hop report or witness; marker, jobs, goals, wait and target unchanged", inventory.DatabaseOID)

	authority, err := broker.load()
	require.NoError(t, err)
	require.Equal(t, "release not authorized by reconciliation", broker.operator(t, ctx, formerOperator)(authority.Epoch))
	require.NoError(t, verifyDenial(ctx))
	require.NoError(t, writer.Close())
	require.NoError(t, reader.Close())
	require.Eventually(t, func() bool {
		var drained bool
		return control.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE datname='retirement_refusal') AND NOT EXISTS(SELECT FROM pg_prepared_xacts WHERE database='retirement_refusal')`).Scan(&drained) == nil && drained
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, verifyDenial(ctx))
	require.NoError(t, broker.certify(authority))
	require.Equal(t, "released", broker.operator(t, ctx, formerOperator)(authority.Epoch))
	require.NoError(t, pool.QueryRowContext(ctx, stateSQL).Scan(&marker, &witness, &reopened))
	require.Equal(t, 9, marker)
	require.False(t, witness)
	require.Equal(t, baseline, reopened)
	var oid int64
	var superuser bool
	var waitState, waitGoal string
	require.NoError(t, pool.QueryRowContext(ctx, `SELECT (SELECT oid FROM pg_database WHERE datname=current_database()),
	 (SELECT rolsuper FROM pg_roles WHERE rolname=current_user), wait->>'state', wait#>>'{dependencies,0,target,goalId}'
	 FROM pgjobdb.dependency_wait_info('c2','consumer','legacy') AS wait`).Scan(&oid, &superuser, &waitState, &waitGoal))
	require.Equal(t, inventory.DatabaseOID, oid)
	require.False(t, superuser)
	require.Equal(t, "PENDING", waitState)
	require.Equal(t, goal, waitGoal)
	probe := exec.CommandContext(ctx, "/bin/sh", "-c", `test -w "$1" && exec 3>>"$1/artifact" && test ! -e "$1/new"`, "writer", share)
	probe.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 1, Gid: 1}}
	require.NoError(t, probe.Run())
	t.Log("Both stores stayed denied through drain and reconciliation; reopened the same store as a non-superuser via the format-9 wait API; shared writer reopened unchanged")
}

func TestOfflineRetirementCommitRecovery(t *testing.T) {
	exercise := func(ctx context.Context, control *sql.DB, dsn string) {
		_, err := control.ExecContext(ctx, `CREATE ROLE retirement_writer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'disposable-retirement';`)
		require.NoError(t, err)
		_, err = control.ExecContext(ctx, `CREATE DATABASE retirement_fixture`)
		require.NoError(t, err)
		_, err = control.ExecContext(ctx, `GRANT CREATE ON DATABASE retirement_fixture TO retirement_writer`)
		require.NoError(t, err)
		controlDSN := dsn
		dsn += " dbname=retirement_fixture user=retirement_writer password=disposable-retirement"
		if share := os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE"); share != "" {
			setup, err := sql.Open("postgres", controlDSN+" dbname=retirement_fixture")
			require.NoError(t, err)
			_, err = setup.ExecContext(ctx, `GRANT CREATE ON SCHEMA public TO retirement_writer`)
			require.NoError(t, err)
			require.NoError(t, setup.Close())
			t.Setenv("FIXTURE_ARTIFACT_STORE", filepath.Join(share, "blobs"))
			runFrozenFormat17(t, ctx, dsn, "seed-artifact")
		} else {
			runFrozenFormat17(t, ctx, dsn, "fresh")
		}
		connector, err := pq.NewConnector(dsn)
		require.NoError(t, err)
		fault := &lostCommitConnector{Connector: connector}
		writerPool := sql.OpenDB(fault)
		defer writerPool.Close()
		writerPool.SetMaxIdleConns(0)
		readerPool := sql.OpenDB(connector)
		defer readerPool.Close()
		readerPool.SetMaxIdleConns(0)
		writer, err := writerPool.Conn(ctx)
		require.NoError(t, err)
		defer writer.Close()
		reader, err := readerPool.Conn(ctx)
		require.NoError(t, err)
		defer reader.Close()
		foreign, err := readerPool.Conn(ctx)
		require.NoError(t, err)
		defer foreign.Close()
		var superuser bool
		var databaseOID int64
		var version string
		require.NoError(t, reader.QueryRowContext(ctx, `SELECT rolsuper,(SELECT oid FROM pg_database WHERE datname=current_database()),current_setting('server_version') FROM pg_roles WHERE rolname=current_user`).Scan(&superuser, &databaseOID, &version))
		require.False(t, superuser)
		t.Logf("PostgreSQL %s, runtime role NOSUPERUSER, database OID %d", version, databaseOID)
		_, err = control.ExecContext(ctx, `ALTER DATABASE retirement_fixture ALLOW_CONNECTIONS false`)
		require.NoError(t, err)
		denied := func() {
			probe := sql.OpenDB(connector)
			defer probe.Close()
			var pgErr *pq.Error
			require.ErrorAs(t, probe.PingContext(ctx), &pgErr)
			require.Equal(t, pq.ErrorCode("55000"), pgErr.Code)
		}
		denied()
		_, err = writer.ExecContext(ctx, `ALTER DATABASE retirement_fixture ALLOW_CONNECTIONS true`)
		require.ErrorContains(t, err, "must be owner")
		var inventory, retained, staged bytes.Buffer
		loss := make(chan struct{})
		var shareVerify func(context.Context) error
		var drainShare func()
		var setShare func(bool) error
		var broker *rehearsalAdmission
		var pendingRelease func(int) string
		var authority rehearsalAuthority
		if os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_DENIAL") == "1" {
			shareVerify, drainShare, setShare = prepareRehearsalShare(t, ctx)
			broker, pendingRelease = prepareTakeover(t, ctx, control, controlDSN, setShare, shareVerify)
		}
		attempt := installer.OfflineRetirement{Epoch: "attempt", RecoveryPoint: "disposable", Writer: writer, Reader: reader,
			Fence: rehearsalFence{"attempt", loss, shareVerify}, Inventory: &inventory, Retained: &retained, Retired: &staged}
		if shareVerify != nil {
			_, err := attempt.Run(ctx)
			require.ErrorContains(t, err, "shared-store operation still holds an open descriptor")
			require.Empty(t, inventory.Bytes())
			drainShare()
			require.NoError(t, shareVerify(ctx))
			t.Log("shared-store operation drained; late append and new UID 1 append/create denied")
			if hook := os.Getenv("PGJOBDB_TEST_RECOVERY_POINT_HOOK"); hook != "" {
				runRecoveryPointHook(t, ctx, hook, "direct")
			}
		}
		_, err = attempt.Run(ctx)
		require.ErrorContains(t, err, "session exclusion not confirmed")
		require.Empty(t, inventory.Bytes())
		require.NoError(t, foreign.Close())
		recovery := installer.OfflineRetirementRecovery{Epoch: "recovery", Attempt: "attempt", RecoveryPoint: "disposable", DatabaseOID: databaseOID,
			Reader: reader, Fence: rehearsalFence{"recovery", make(chan struct{}), shareVerify}}
		fault.lose.Store(true)
		committing, resumeCommit := make(chan struct{}), make(chan struct{})
		stopWait := make(chan struct{})
		defer close(stopWait)
		fault.beforeCommit = func() {
			close(committing)
			select {
			case <-resumeCommit:
			case <-stopWait:
			case <-ctx.Done():
			}
		}
		type runOutcome struct {
			result installer.OfflineRetirementResult
			err    error
		}
		completed := make(chan runOutcome, 1)
		go func() {
			result, err := attempt.Run(ctx)
			completed <- runOutcome{result, err}
		}()
		select {
		case <-committing:
		case outcome := <-completed:
			t.Fatalf("attempt stopped before COMMIT: %v", outcome.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if broker != nil {
			authority = attemptTakeover(t, ctx, broker, pendingRelease)
		}
		confirmed, err := recovery.ConfirmCommit(ctx, staged.Bytes())
		require.ErrorContains(t, err, "session exclusion not confirmed", "the old COMMIT may still execute")
		require.False(t, confirmed.Committed)
		denied()
		if shareVerify != nil {
			require.NoError(t, shareVerify(ctx))
		}
		close(resumeCommit)
		outcome := <-completed
		require.ErrorContains(t, outcome.err, "retirement commit not confirmed")
		require.False(t, outcome.result.Retired.Committed)
		require.NotEmpty(t, staged.Bytes())
		close(loss)
		confirmed, err = recovery.ConfirmCommit(ctx, staged.Bytes())
		require.ErrorContains(t, err, "session exclusion not confirmed", "the old writer has not drained")
		require.False(t, confirmed.Committed)
		require.NoError(t, writer.Close())
		wrong := append(append([]byte{}, staged.Bytes()...), ' ')
		confirmed, err = recovery.ConfirmCommit(ctx, wrong)
		require.ErrorContains(t, err, "staged commit witness missing")
		require.False(t, confirmed.Committed)
		confirmed, err = recovery.ConfirmCommit(ctx, staged.Bytes())
		require.NoError(t, err)
		require.True(t, confirmed.Committed)
		require.Equal(t, outcome.result.Retired.ReportSHA256, confirmed.ReportSHA256)
		denied()
		t.Log("foreign writer, pending COMMIT, and undrained takeover refused; exact lost COMMIT reconciled under both gates")
		if broker != nil {
			require.NoError(t, reader.Close())
			finishTakeover(t, ctx, control, connector, broker, authority)
			require.NoError(t, broker.reclose())
			denied()
			require.NoError(t, shareVerify(ctx))
		}
	}
	if dsn := os.Getenv("PGJOBDB_TEST_OFFLINE_CONTROL_DSN"); dsn != "" {
		ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
		defer cancel()
		control, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		defer control.Close()
		exercise(ctx, control, dsn)
		return
	}
	withBareDatabaseDSN(t, exercise)
}

func runRecoveryPointHook(t *testing.T, ctx context.Context, hook, lane string) {
	t.Helper()
	command := exec.CommandContext(ctx, "python3", "-B", hook, "checkpoint", filepath.Dir(os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")), lane)
	output, err := command.CombinedOutput()
	t.Logf("Recovery point:\n%s", output)
	require.NoError(t, err)
}

func TestOfflineRetirementSeededTwoHop(t *testing.T) {
	exercise := func(ctx context.Context, control *sql.DB, dsn string) {
		_, err := control.ExecContext(ctx, `CREATE ROLE retirement_two_hop LOGIN NOSUPERUSER`)
		require.NoError(t, err)
		_, err = control.ExecContext(ctx, `CREATE DATABASE retirement_seeded`)
		require.NoError(t, err)
		_, err = control.ExecContext(ctx, `GRANT CREATE ON DATABASE retirement_seeded TO retirement_two_hop`)
		require.NoError(t, err)
		if os.Getenv("PGJOBDB_TEST_OFFLINE_CONTROL_DSN") == "" {
			dsn += " dbname=retirement_seeded"
		} else {
			dsn += " dbname=retirement_seeded user=retirement_two_hop"
		}
		pool, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		defer pool.Close()
		pool.SetMaxIdleConns(0)
		_, err = pool.ExecContext(ctx, format9)
		require.NoError(t, err)
		historicalJob(t, ctx, pool, 9, "producer")
		historicalJob(t, ctx, pool, 9, "consumer")
		_, err = pool.ExecContext(ctx, `SELECT pgjobdb._register_wait('c2','consumer',
            '{"waitId":"waiting-exact","dependencies":[{"target":{"jobId":"producer"},"condition":"success"}]}')`)
		require.NoError(t, err)
		writer, err := pool.Conn(ctx)
		require.NoError(t, err)
		defer writer.Close()
		reader, err := pool.Conn(ctx)
		require.NoError(t, err)
		defer reader.Close()
		_, err = control.ExecContext(ctx, `ALTER DATABASE retirement_seeded ALLOW_CONNECTIONS false`)
		require.NoError(t, err)
		const preserved = `SELECT jsonb_build_object('wait',(SELECT to_jsonb(w) FROM pgjobdb.dependency_waits w WHERE wait_id='waiting-exact'),
            'target',(SELECT to_jsonb(target) FROM pgjobdb.dependency_targets target WHERE wait_id='waiting-exact'),
            'jobs',(SELECT jsonb_agg(jsonb_build_array(job_id,tenant_id,created_at) ORDER BY job_id) FROM pgjobdb.jobs))::text`
		var baseline string
		require.NoError(t, reader.QueryRowContext(ctx, preserved).Scan(&baseline))
		require.Contains(t, baseline, `"state": "PENDING"`)
		var shareVerify func(context.Context) error
		if hook := os.Getenv("PGJOBDB_TEST_RECOVERY_POINT_HOOK"); hook != "" {
			share, drain, _ := prepareRehearsalShare(t, ctx)
			drain()
			shareVerify = share
			require.NoError(t, shareVerify(ctx))
			file := filepath.Join(filepath.Dir(os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")), "seeded-baseline.json")
			require.NoError(t, os.WriteFile(file, []byte(baseline+"\n"), 0600))
			require.NoError(t, os.WriteFile(filepath.Join(filepath.Dir(file), "seeded-snapshot.sql"), []byte(preserved), 0600))
			runRecoveryPointHook(t, ctx, hook, "seeded")
		}
		var inventory, retained, retired bytes.Buffer
		attempt := installer.OfflineRetirement{Epoch: "seeded-epoch", RecoveryPoint: "seeded-recovery-point", Writer: writer, Reader: reader,
			Fence: rehearsalFence{"seeded-epoch", make(chan struct{}), shareVerify}, Inventory: &inventory, Retained: &retained, Retired: &retired}
		result, err := attempt.Run(ctx)
		require.NoError(t, err)
		require.Equal(t, 9, result.Inventory.SourceFormat)
		require.True(t, result.Retained.Committed)
		require.True(t, result.Retired.Committed)
		var migrated string
		require.NoError(t, reader.QueryRowContext(ctx, preserved).Scan(&migrated))
		require.JSONEq(t, baseline, migrated)
		_, err = attempt.Run(ctx)
		require.Error(t, err, "a completed two-hop run may not reuse its first all-clear")
		t.Logf("Seeded 9→17→18, exact wait and job identities unchanged; staged SHA-256 %s and %s", result.Retained.ReportSHA256, result.Retired.ReportSHA256)
	}
	if dsn := os.Getenv("PGJOBDB_TEST_OFFLINE_CONTROL_DSN"); dsn != "" {
		t.Run("candidate_free_refusal_and_old_runtime_reopen", func(t *testing.T) {
			path := filepath.Join(filepath.Dir(os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")), "refusal")
			require.NoError(t, os.Mkdir(path, 0755))
			t.Setenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE", filepath.Join(path, "shared"))
			testOfflineRetirementCandidateFreeWait(t)
		})
		ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
		defer cancel()
		control, err := sql.Open("postgres", dsn)
		require.NoError(t, err)
		defer control.Close()
		exercise(ctx, control, dsn)
		return
	}
	withBareDatabaseDSN(t, exercise)
}

type reportWriterFunc func([]byte) (int, error)

func (write reportWriterFunc) Write(report []byte) (int, error) { return write(report) }

func TestOfflineRetirementInvalidatesNoWriteGap(t *testing.T) {
	withBareDatabaseDSN(t, func(ctx context.Context, control *sql.DB, dsn string) {
		_, err := control.ExecContext(ctx, `CREATE DATABASE retirement_gap`)
		require.NoError(t, err)
		pool, err := sql.Open("postgres", dsn+" dbname=retirement_gap")
		require.NoError(t, err)
		defer pool.Close()
		writer, err := pool.Conn(ctx)
		require.NoError(t, err)
		defer writer.Close()
		reader, err := pool.Conn(ctx)
		require.NoError(t, err)
		defer reader.Close()
		_, err = writer.ExecContext(ctx, format9)
		require.NoError(t, err)
		_, err = control.ExecContext(ctx, `ALTER DATABASE retirement_gap ALLOW_CONNECTIONS false`)
		require.NoError(t, err)
		lost := make(chan struct{})
		var retained, retired bytes.Buffer
		attempt := installer.OfflineRetirement{Epoch: "before-gap", RecoveryPoint: "gap-baseline", Writer: writer, Reader: reader,
			Fence: rehearsalFence{epoch: "before-gap", lost: lost}, Retained: &retained, Retired: &retired,
			Inventory: reportWriterFunc(func(report []byte) (int, error) {
				_, err := control.ExecContext(ctx, `ALTER DATABASE retirement_gap ALLOW_CONNECTIONS true`)
				require.NoError(t, err)
				_, err = control.ExecContext(ctx, `ALTER DATABASE retirement_gap ALLOW_CONNECTIONS false`)
				require.NoError(t, err)
				close(lost)
				return len(report), nil
			})}
		result, err := attempt.Run(ctx)
		require.ErrorContains(t, err, "writer exclusion lost")
		require.True(t, result.Inventory.Clear(), "an earlier all-clear is invalidated despite a no-write reconnect window")
		require.Empty(t, retained.Bytes())
		require.Empty(t, retired.Bytes())
		var version int
		var witnessed bool
		require.NoError(t, reader.QueryRowContext(ctx, `SELECT format_version,to_regnamespace('pgjobdb_offline') IS NOT NULL FROM pgjobdb.installation`).Scan(&version, &witnessed))
		require.Equal(t, 9, version)
		require.False(t, witnessed)
	})
}
