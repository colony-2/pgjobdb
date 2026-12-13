package installer_test

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

const (
	formerOperator    uint32 = 2
	successorOperator uint32 = 33
)

func prepareRehearsalAdmission(t *testing.T, ctx context.Context, control *sql.DB, database string, setShare func(bool) error, verifyShare func(context.Context) error) *rehearsalAdmission {
	t.Helper()
	share := os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")
	require.NotEmpty(t, share)
	root := filepath.Dir(share)
	setDatabase := func(open bool) error {
		_, err := control.ExecContext(ctx, fmt.Sprintf("ALTER DATABASE %s ALLOW_CONNECTIONS %t", pq.QuoteIdentifier(database), open))
		return err
	}
	closed := func() error {
		var denied bool
		if err := control.QueryRowContext(ctx, `SELECT NOT datallowconn FROM pg_database WHERE datname=$1`, database).Scan(&denied); err != nil {
			return err
		}
		if !denied {
			return errors.New("PostgreSQL gate opened")
		}
		for _, path := range []string{share, filepath.Join(share, "artifact")} {
			info, err := os.Stat(path)
			if err != nil {
				return err
			}
			if info.Mode().Perm()&0222 != 0 {
				return fmt.Errorf("shared-store gate opened: %s", path)
			}
		}
		return nil
	}
	open := func() error {
		if err := verifyShare(ctx); err != nil {
			return err
		}
		var drained bool
		if err := control.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE datname=$1) AND NOT EXISTS(SELECT FROM pg_prepared_xacts WHERE database=$1)`, database).Scan(&drained); err != nil {
			return err
		}
		if !drained {
			return errors.New("unresolved PostgreSQL operation at release")
		}
		if err := setShare(true); err != nil {
			return err
		}
		return setDatabase(true)
	}
	return startRehearsalAdmission(t, root, formerOperator, closed, open, func() error {
		return errors.Join(setDatabase(false), setShare(false))
	})
}

func prepareTakeover(t *testing.T, ctx context.Context, control *sql.DB, controlDSN string, setShare func(bool) error, verifyShare func(context.Context) error) (*rehearsalAdmission, func(int) string) {
	t.Helper()
	share := os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE")
	broker := prepareRehearsalAdmission(t, ctx, control, "retirement_fixture", setShare, verifyShare)
	probe := func(uid uint32, args []string, message string) {
		cmd := exec.CommandContext(ctx, args[0], args[1:]...)
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: uid, Groups: []uint32{}}}
		output, err := cmd.CombinedOutput()
		require.Error(t, err, "%s", output)
		require.Contains(t, string(output), message)
	}
	psql := os.Getenv("PGJOBDB_TEST_DIRECT_PSQL")
	require.NotEmpty(t, psql)
	for _, uid := range []uint32{formerOperator, successorOperator} {
		probe(uid, []string{psql, "-wX", controlDSN, "-c", "ALTER DATABASE retirement_fixture ALLOW_CONNECTIONS true"}, "Peer authentication failed")
		probe(uid, []string{"/bin/chmod", "u+w", share}, "Operation not permitted")
		probe(uid, []string{"/bin/sh", "-c", `printf bad >"$1"`, "operator", broker.journal}, "Permission denied")
	}
	t.Log("direct SQL gate, POSIX gate, and journal mutation denied to both operator peers")
	require.NoError(t, broker.closed())
	return broker, broker.operator(t, ctx, formerOperator)
}

func attemptTakeover(t *testing.T, ctx context.Context, broker *rehearsalAdmission, delayed func(int) string) rehearsalAuthority {
	t.Helper()
	authority, err := broker.takeOver(successorOperator)
	require.NoError(t, err)
	require.Equal(t, 2, authority.Epoch)
	require.Equal(t, "stale release authority", delayed(1))
	require.NoError(t, broker.closed())
	require.Equal(t, "stale release authority", broker.operator(t, ctx, formerOperator)(authority.Epoch))
	require.NoError(t, broker.closed())
	require.Equal(t, "release not authorized by reconciliation", broker.operator(t, ctx, successorOperator)(authority.Epoch))
	require.NoError(t, broker.closed())
	t.Log("epoch 2 durably replaced epoch 1 with both gates closed; delayed old release, old UID with current epoch and premature successor denied")
	return authority
}

func finishTakeover(t *testing.T, ctx context.Context, control *sql.DB, connector *pq.Connector, broker *rehearsalAdmission, authority rehearsalAuthority) {
	t.Helper()
	require.Eventually(t, func() bool {
		var drained bool
		return control.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT FROM pg_stat_activity WHERE datname='retirement_fixture')`).Scan(&drained) == nil && drained
	}, 3*time.Second, 10*time.Millisecond)
	require.NoError(t, broker.certify(authority))
	require.Equal(t, "stale release authority", broker.operator(t, ctx, formerOperator)(authority.Epoch))
	require.NoError(t, broker.closed())
	require.Equal(t, "released", broker.operator(t, ctx, successorOperator)(authority.Epoch))
	pool := sql.OpenDB(connector)
	defer pool.Close()
	var version, commits int
	require.NoError(t, pool.QueryRowContext(ctx, `SELECT format_version,(SELECT count(*) FROM pgjobdb_offline.retirement_commits) FROM pgjobdb.installation`).Scan(&version, &commits))
	require.Equal(t, 18, version)
	require.Equal(t, 1, commits)
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", `test -w "$1" && test -w "$1/artifact" && test ! -e "$1/new"`, "writer", os.Getenv("PGJOBDB_TEST_DISPOSABLE_POSIX_SHARE"))
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 1, Gid: 1}}
	require.NoError(t, cmd.Run())
	t.Log("only successor reopened both stores; prior COMMIT and descriptor drained before release, marker and single witness unchanged")
}

type rehearsalAuthority struct {
	Epoch      int
	Owner      uint32
	Reconciled bool
	Released   bool
}

type rehearsalAdmission struct {
	mu      sync.Mutex
	journal string
	socket  string
	closed  func() error
	open    func() error
	reclose func() error
}

func startRehearsalAdmission(t *testing.T, root string, owner uint32, closed, open, reclose func() error) *rehearsalAdmission {
	t.Helper()
	broker := &rehearsalAdmission{journal: filepath.Join(root, "authority.json"), socket: filepath.Join(root, "release.sock"), closed: closed, open: open, reclose: reclose}
	require.NoError(t, broker.save(rehearsalAuthority{Epoch: 1, Owner: owner}))
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: broker.socket, Net: "unix"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	require.NoError(t, os.Chmod(broker.socket, 0666))
	go func() {
		for {
			conn, err := listener.AcceptUnix()
			if err != nil {
				return
			}
			go broker.serve(conn)
		}
	}()
	return broker
}

func (broker *rehearsalAdmission) save(authority rehearsalAuthority) error {
	file, err := os.OpenFile(broker.journal+".next", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(json.NewEncoder(file).Encode(authority), file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), broker.journal); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(broker.journal))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (broker *rehearsalAdmission) load() (rehearsalAuthority, error) {
	var authority rehearsalAuthority
	raw, err := os.ReadFile(broker.journal)
	if err != nil {
		return authority, err
	}
	err = json.Unmarshal(raw, &authority)
	return authority, err
}

func (broker *rehearsalAdmission) takeOver(owner uint32) (rehearsalAuthority, error) {
	broker.mu.Lock()
	defer broker.mu.Unlock()
	authority, err := broker.load()
	if err != nil {
		return authority, err
	}
	if err := broker.closed(); err != nil {
		return authority, err
	}
	authority = rehearsalAuthority{Epoch: authority.Epoch + 1, Owner: owner}
	return authority, broker.save(authority)
}

func (broker *rehearsalAdmission) certify(verified rehearsalAuthority) error {
	broker.mu.Lock()
	defer broker.mu.Unlock()
	authority, err := broker.load()
	if err != nil {
		return err
	}
	if authority != verified || authority.Released {
		return errors.New("reconciliation authority changed")
	}
	if err := broker.closed(); err != nil {
		return err
	}
	authority.Reconciled = true
	return broker.save(authority)
}

func (broker *rehearsalAdmission) release(uid uint32, epoch int) error {
	broker.mu.Lock()
	defer broker.mu.Unlock()
	authority, err := broker.load()
	if err != nil {
		return err
	}
	if authority.Owner != uid || authority.Epoch != epoch {
		return errors.New("stale release authority")
	}
	if !authority.Reconciled || authority.Released {
		return errors.New("release not authorized by reconciliation")
	}
	if err := broker.closed(); err != nil {
		return err
	}
	if err := broker.open(); err != nil {
		return errors.Join(err, broker.reclose(), broker.closed())
	}
	authority.Released = true
	if err := broker.save(authority); err != nil {
		return errors.Join(err, broker.reclose(), broker.closed())
	}
	return nil
}

func (broker *rehearsalAdmission) serve(conn *net.UnixConn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(45 * time.Second))
	raw, err := conn.SyscallConn()
	if err != nil {
		return
	}
	var credentials *syscall.Ucred
	if err := raw.Control(func(fd uintptr) {
		credentials, _ = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil || credentials == nil {
		return
	}
	if _, err := fmt.Fprintln(conn, "accepted"); err != nil {
		return
	}
	var epoch int
	if _, err := fmt.Fscan(conn, &epoch); err != nil {
		return
	}
	if err := broker.release(credentials.Uid, epoch); err != nil {
		_, _ = fmt.Fprintln(conn, err)
		return
	}
	_, _ = fmt.Fprintln(conn, "released")
}

func (broker *rehearsalAdmission) operator(t *testing.T, ctx context.Context, uid uint32) func(int) string {
	t.Helper()
	program, err := os.Executable()
	require.NoError(t, err)
	child := exec.CommandContext(ctx, program, "-test.run=^$")
	child.Env = append(os.Environ(), "PGJOBDB_TEST_ADMISSION_PEER="+broker.socket)
	child.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: uid, Gid: uid, Groups: []uint32{}}}
	input, err := child.StdinPipe()
	require.NoError(t, err)
	output, err := child.StdoutPipe()
	require.NoError(t, err)
	child.Stderr = os.Stderr
	require.NoError(t, child.Start())
	t.Cleanup(func() { _ = child.Process.Kill(); _ = child.Wait() })
	reader := bufio.NewReader(output)
	accepted, err := reader.ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "accepted\n", accepted)
	return func(epoch int) string {
		t.Helper()
		_, err := fmt.Fprintln(input, epoch)
		require.NoError(t, err)
		require.NoError(t, input.Close())
		result, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.NoError(t, child.Wait())
		return strings.TrimSpace(result)
	}
}

func init() {
	if socket := os.Getenv("PGJOBDB_TEST_ADMISSION_PEER"); socket != "" {
		if err := actAsRehearsalOperator(socket); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
}

func actAsRehearsalOperator(socket string) error {
	conn, err := net.DialTimeout("unix", socket, 5*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	reader := bufio.NewReader(conn)
	accepted, err := reader.ReadString('\n')
	if err != nil {
		return err
	}
	fmt.Print(accepted)
	request, err := bufio.NewReader(os.Stdin).ReadString('\n')
	if err != nil {
		return err
	}
	if _, err := fmt.Fprint(conn, request); err != nil {
		return err
	}
	result, err := reader.ReadString('\n')
	if err == nil {
		fmt.Print(result)
	}
	return err
}
