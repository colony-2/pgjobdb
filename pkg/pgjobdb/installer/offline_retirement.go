package installer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// OfflineRetirementFence is supplied by the admission operator, not by the
// migration runner. ExclusionLost must signal every interruption (including
// an open-and-reclosed gate), and Verify must reject an invalidated epoch.
// Neither method may change admission or allow execution to reopen a gate.
type OfflineRetirementFence interface {
	ExclusionLost() <-chan struct{}
	Verify(context.Context, string) error
}

type OfflineRetirement struct {
	Epoch, RecoveryPoint         string
	Writer, Reader               *sql.Conn
	Fence                        OfflineRetirementFence
	Inventory, Retained, Retired io.Writer
}

type OfflineRetirementResult struct {
	Inventory RetirementInventory `json:"inventory"`
	Retained  CommitConfirmation  `json:"retained"`
	Retired   CommitConfirmation  `json:"retired"`
}

type offlineBackend struct {
	database int64
	pid      int
	started  time.Time
}

func readOfflineBackend(ctx context.Context, conn *sql.Conn) (offlineBackend, error) {
	var id offlineBackend
	err := conn.QueryRowContext(ctx, `SELECT d.oid, a.pid, a.backend_start FROM pg_database d
 JOIN pg_stat_activity a ON a.datid=d.oid AND a.pid=pg_backend_pid()`).Scan(&id.database, &id.pid, &id.started)
	return id, err
}

// Run uses caller-owned, pre-opened sessions and durable report outputs. No
// gate is released here; interruption or an uncertain commit requires operator
// reconciliation and drain before another writer is admitted.
func (run OfflineRetirement) Run(ctx context.Context) (result OfflineRetirementResult, err error) {
	if ctx == nil || run.Epoch == "" || run.RecoveryPoint == "" || run.Fence == nil || run.Writer == nil || run.Reader == nil || run.Writer == run.Reader || run.Inventory == nil || run.Retained == nil || run.Retired == nil {
		return result, fmt.Errorf("pgjobdb: offline retirement requires an admission epoch, recovery point, two pinned sessions and staged reports")
	}
	lost := run.Fence.ExclusionLost()
	if lost == nil {
		return result, fmt.Errorf("pgjobdb: missing continuous exclusion monitor")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-lost:
			cancel()
		case <-ctx.Done():
		}
	}()
	defer func() {
		select {
		case <-lost:
			err = errors.Join(err, fmt.Errorf("pgjobdb: writer exclusion lost; epoch and all-clear invalidated; keep both gates closed and reconcile"))
		default:
		}
	}()
	writer, err := readOfflineBackend(ctx, run.Writer)
	if err != nil {
		return result, err
	}
	reader, err := readOfflineBackend(ctx, run.Reader)
	if err != nil {
		return result, err
	}
	if writer.database != reader.database || writer.pid == reader.pid {
		return result, fmt.Errorf("pgjobdb: inconsistent maintenance sessions")
	}
	check := func() error {
		return checkOfflineExclusion(ctx, run.Fence, lost, run.Epoch, run.Reader, reader, writer)
	}
	if err := check(); err != nil {
		return result, err
	}
	tx, err := run.Reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return result, err
	}
	result.Inventory, err = checkGoalRetirement(ctx, tx)
	rollbackErr := tx.Rollback()
	if err != nil || rollbackErr != nil {
		return result, errors.Join(err, rollbackErr)
	}
	if err := json.NewEncoder(run.Inventory).Encode(struct {
		Epoch, RecoveryPoint string
		RetirementInventory
	}{run.Epoch, run.RecoveryPoint, result.Inventory}); err != nil {
		return result, err
	}
	if err := check(); err != nil {
		return result, err
	}
	if !result.Inventory.Clear() {
		return result, fmt.Errorf("pgjobdb: retirement blocked; resolve recorded work under the matching old runtime")
	}
	witness := func(tx *sql.Tx, confirmation CommitConfirmation) error {
		if err := check(); err != nil {
			return err
		}
		return recordRetirementCommit(ctx, tx, run.Epoch, run.RecoveryPoint, confirmation)
	}
	if result.Inventory.SourceFormat < retainedFormat {
		result.Retained, err = applyRetainedFormat(ctx, run.Writer, run.Retained, result.Inventory.SourceFormat, witness)
		if err != nil {
			return result, err
		}
		if err := check(); err != nil {
			return result, err
		}
		if err := readRetirementCommit(ctx, run.Reader, run.Epoch, run.RecoveryPoint, result.Retained); err != nil {
			return result, err
		}
	}
	result.Retired, err = applyRetirement(ctx, run.Writer, run.Retired, writer.database, witness)
	if err != nil {
		return result, err
	}
	if err := check(); err != nil {
		return result, err
	}
	if err := readRetirementCommit(ctx, run.Reader, run.Epoch, run.RecoveryPoint, result.Retired); err != nil {
		return result, err
	}
	return result, check()
}

func checkOfflineExclusion(ctx context.Context, fence OfflineRetirementFence, lost <-chan struct{}, epoch string, connection *sql.Conn, reader, writer offlineBackend) error {
	checkLoss := func() error {
		select {
		case <-lost:
			return fmt.Errorf("pgjobdb: writer exclusion lost")
		default:
			return ctx.Err()
		}
	}
	if err := checkLoss(); err != nil {
		return err
	}
	if err := fence.Verify(ctx, epoch); err != nil {
		return fmt.Errorf("pgjobdb: writer exclusion not confirmed: %w", err)
	}
	var valid bool
	err := connection.QueryRowContext(ctx, `SELECT NOT d.datallowconn
 AND NOT EXISTS(SELECT FROM pg_prepared_xacts WHERE database=d.datname)
 AND (SELECT count(*)=CASE WHEN $4=0 THEN 1 ELSE 2 END AND bool_and(
   (pid=$2 AND backend_start=$3 OR pid=$4 AND backend_start=$5) AND backend_type='client backend')
   FROM pg_stat_activity WHERE datid=d.oid)
 FROM pg_database d WHERE d.oid=$1 AND datname=current_database()`, reader.database, reader.pid, reader.started, writer.pid, writer.started).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("pgjobdb: PostgreSQL admission or session exclusion not confirmed")
	}
	return checkLoss()
}

// OfflineRetirementRecovery verifies the commit of one staged hop under a
// separate recovery epoch. The operator must retain both admission denies and
// drain outstanding shared-store operations before attesting recovery. The
// previous writer must have exited; only the pinned reader may remain.
type OfflineRetirementRecovery struct {
	Epoch, Attempt, RecoveryPoint string
	DatabaseOID                   int64
	Reader                        *sql.Conn
	Fence                         OfflineRetirementFence
}

// ConfirmCommit verifies the exact staged bytes against a transaction-bound
// witness. An error is not evidence of rollback. The result is not permission
// to reopen either store or to continue an invalidated two-hop attempt.
func (recovery OfflineRetirementRecovery) ConfirmCommit(ctx context.Context, staged []byte) (CommitConfirmation, error) {
	if ctx == nil || recovery.Epoch == "" || recovery.Attempt == "" || recovery.Attempt == recovery.Epoch || recovery.RecoveryPoint == "" || recovery.DatabaseOID <= 0 || recovery.Reader == nil || recovery.Fence == nil {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: recovery requires separate authority, the original database and recovery point, and a pinned reader")
	}
	lost := recovery.Fence.ExclusionLost()
	if lost == nil {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: missing recovery exclusion monitor")
	}
	var report struct{ SourceFormat, TargetFormat int }
	if err := json.Unmarshal(staged, &report); err != nil {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: read staged report: %w", err)
	}
	if !(report.TargetFormat == retainedFormat && report.SourceFormat >= 9 && report.SourceFormat < retainedFormat || report.TargetFormat == FormatVersion && report.SourceFormat == retainedFormat) {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: report does not describe a supported retirement hop")
	}
	reader, err := readOfflineBackend(ctx, recovery.Reader)
	if err != nil {
		return CommitConfirmation{}, err
	}
	if reader.database != recovery.DatabaseOID {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: recovery database identity changed")
	}
	check := func() error {
		return checkOfflineExclusion(ctx, recovery.Fence, lost, recovery.Epoch, recovery.Reader, reader, offlineBackend{})
	}
	if err := check(); err != nil {
		return CommitConfirmation{}, err
	}
	digest := sha256.Sum256(staged)
	confirmation := CommitConfirmation{SourceFormat: report.SourceFormat, TargetFormat: report.TargetFormat, ReportSHA256: hex.EncodeToString(digest[:])}
	if err := readRetirementCommit(ctx, recovery.Reader, recovery.Attempt, recovery.RecoveryPoint, confirmation); err != nil {
		return confirmation, err
	}
	if err := check(); err != nil {
		return confirmation, err
	}
	confirmation.Committed = true
	return confirmation, nil
}

func recordRetirementCommit(ctx context.Context, tx *sql.Tx, epoch, recovery string, confirmation CommitConfirmation) error {
	// Keep the witness outside the format-17 project structure digest so a
	// committed first hop still reopens with that unmodified historical runtime.
	if _, err := tx.ExecContext(ctx, `CREATE SCHEMA IF NOT EXISTS pgjobdb_offline;
 CREATE TABLE IF NOT EXISTS pgjobdb_offline.retirement_commits (
 epoch text NOT NULL, recovery_point text NOT NULL, source_format integer NOT NULL, target_format integer NOT NULL,
 report_sha256 text NOT NULL, PRIMARY KEY(epoch,target_format))`); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO pgjobdb_offline.retirement_commits VALUES($1,$2,$3,$4,$5)`, epoch, recovery, confirmation.SourceFormat, confirmation.TargetFormat, confirmation.ReportSHA256)
	return err
}

func readRetirementCommit(ctx context.Context, reader *sql.Conn, epoch, recovery string, expected CommitConfirmation) error {
	tx, err := reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pgjobdb_offline.retirement_commits
 WHERE epoch=$1 AND recovery_point=$2 AND source_format=$3 AND target_format=$4 AND report_sha256=$5)`,
		epoch, recovery, expected.SourceFormat, expected.TargetFormat, expected.ReportSHA256).Scan(&valid)
	if err != nil || !valid {
		return errors.Join(fmt.Errorf("pgjobdb: staged commit witness missing or unreadable"), err)
	}
	if expected.TargetFormat == FormatVersion {
		return validateFormat18(ctx, tx)
	}
	version, err := inspectInstallation(ctx, tx)
	if err != nil || version != expected.TargetFormat {
		return errors.Join(fmt.Errorf("pgjobdb: could not reconcile retained format marker"), err)
	}
	if err := validateInput(ctx, tx, version); err != nil {
		return err
	}
	_, err = inspectProjects(ctx, tx)
	return err
}
