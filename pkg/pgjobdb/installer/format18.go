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

	pgsql "github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/projectstorage"
)

type retirementReport struct {
	SourceFormat int                  `json:"sourceFormat"`
	TargetFormat int                  `json:"targetFormat"`
	NoOp         bool                 `json:"noOp"`
	Inventory    *RetirementInventory `json:"lockedInventory,omitempty"`
	RestartLinks []restartLink        `json:"restartLinks,omitempty"`
}

func applyRetirement(ctx context.Context, session *sql.Conn, destination io.Writer, databaseOID int64, beforeCommit func(*sql.Tx, CommitConfirmation) error) (CommitConfirmation, error) {
	tx, err := session.BeginTx(ctx, nil)
	if err != nil {
		return CommitConfirmation{}, err
	}
	defer tx.Rollback()
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('pgjobdb.installation',0))`).Scan(&locked); err != nil {
		return CommitConfirmation{}, err
	}
	if !locked {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: another installer holds the installation lock")
	}
	if err := fenceInstallation(ctx, tx); err != nil {
		return CommitConfirmation{}, err
	}
	inventory, err := checkGoalRetirement(ctx, tx)
	if err != nil {
		return CommitConfirmation{}, err
	}
	report := retirementReport{SourceFormat: inventory.SourceFormat, TargetFormat: FormatVersion, Inventory: &inventory}
	if inventory.DatabaseOID != databaseOID || inventory.SourceFormat != retainedFormat || !inventory.Clear() {
		_, reportErr := stageRetirementReport(destination, report)
		return CommitConfirmation{}, errors.Join(fmt.Errorf("pgjobdb: locked retirement inventory does not authorize format %d migration", FormatVersion), reportErr)
	}
	links, err := planRestartLinks(ctx, tx)
	if err != nil {
		return CommitConfirmation{}, err
	}
	report.RestartLinks = links
	program := pgsql.RetirementSQL
	projectSource, err := projectstorage.ReadGoalRetirementSource(ctx, tx)
	if err != nil {
		return CommitConfirmation{}, err
	}
	if projectSource != nil {
		program, err = projectstorage.GuardSchedulerSQL(program)
		if err != nil {
			return CommitConfirmation{}, err
		}
	}
	if err = executeProgram(ctx, tx, program); err != nil {
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: apply job-only definitions: %w", err)
	}
	for _, link := range links {
		if _, err := tx.ExecContext(ctx, `UPDATE pgjobdb.job_facts SET restart_source_job_id=$3 WHERE tenant_id=$1 AND job_id=$2`, link.TenantID, link.JobID, link.PriorJobID); err != nil {
			return CommitConfirmation{}, err
		}
	}
	if _, err = tx.ExecContext(ctx, pgsql.ProtectRestartSourceSQL); err != nil {
		return CommitConfirmation{}, err
	}
	if err := setFormat(ctx, tx, FormatVersion); err != nil {
		return CommitConfirmation{}, err
	}
	if projectSource != nil {
		if err = projectSource.Certify(ctx, tx); err != nil {
			return CommitConfirmation{}, err
		}
	}
	if err := validateFormat18(ctx, tx); err != nil {
		return CommitConfirmation{}, err
	}
	confirmation, err := stageRetirementReport(destination, report)
	if err != nil {
		return confirmation, err
	}
	if err := beforeCommit(tx, confirmation); err != nil {
		return confirmation, err
	}
	if err := tx.Commit(); err != nil {
		return confirmation, fmt.Errorf("pgjobdb: retirement commit not confirmed; reconcile before retry: %w", err)
	}
	confirmation.Committed = true
	return confirmation, nil
}

func (installer Installer) applyFormat18(ctx context.Context, destination io.Writer) (CommitConfirmation, error) {
	tx, err := installer.begin(ctx, false)
	if err != nil {
		return CommitConfirmation{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('pgjobdb.installation',0))`); err != nil {
		return CommitConfirmation{}, err
	}
	version, err := inspectInstallation(ctx, tx)
	if err != nil {
		return CommitConfirmation{}, err
	}
	switch version {
	case 0:
		if err = executeProgram(ctx, tx, pgsql.TransactionSQL); err != nil {
			return CommitConfirmation{}, fmt.Errorf("pgjobdb: fresh format %d installation: %w", FormatVersion, err)
		}
	case FormatVersion:
	default:
		return CommitConfirmation{}, fmt.Errorf("pgjobdb: format %d requires explicit offline migration to format %d", version, FormatVersion)
	}
	if err = validateFormat18(ctx, tx); err != nil {
		return CommitConfirmation{}, err
	}
	confirmation, err := stageRetirementReport(destination, retirementReport{SourceFormat: version, TargetFormat: FormatVersion, NoOp: version == FormatVersion})
	if err != nil {
		return confirmation, err
	}
	if err = tx.Commit(); err != nil {
		return confirmation, fmt.Errorf("pgjobdb: installation commit not confirmed: %w", err)
	}
	confirmation.Committed = true
	return confirmation, nil
}

func validateFormat18(ctx context.Context, tx *sql.Tx) error {
	version, err := inspectInstallation(ctx, tx)
	if err != nil {
		return err
	}
	if version != FormatVersion {
		return fmt.Errorf("pgjobdb: expected format %d, found %d", FormatVersion, version)
	}
	if err = validateInput(ctx, tx, FormatVersion); err != nil {
		return err
	}
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT to_regclass('pgjobdb.retained_goal_projection') IS NULL
 AND NOT EXISTS (SELECT FROM pg_proc WHERE pronamespace='pgjobdb'::regnamespace
  AND proname IN ('goal_info','fail_goal','_resolve_goal','_goal_members','_validate_selected_goal'))
 AND EXISTS (SELECT FROM pg_attribute WHERE attrelid='pgjobdb.job_facts'::regclass
  AND attname='restart_source_job_id' AND atttypid='text'::regtype AND NOT attnotnull AND NOT attisdropped)
 AND EXISTS (SELECT FROM pg_constraint WHERE conrelid='pgjobdb.dependency_targets'::regclass
  AND conname='exact_dependency_target' AND convalidated)
 AND EXISTS (SELECT FROM pg_trigger WHERE tgrelid='pgjobdb.job_facts'::regclass
  AND tgname='immutable_restart_source' AND tgfoid=to_regprocedure('pgjobdb._immutable_restart_source()') AND tgenabled='O')`).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("pgjobdb: incomplete job-only retirement definitions")
	}
	_, err = inspectProjects(ctx, tx)
	return err
}

func stageRetirementReport(destination io.Writer, report retirementReport) (CommitConfirmation, error) {
	encoded, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return CommitConfirmation{}, err
	}
	encoded = append(encoded, '\n')
	if destination != nil {
		written, err := destination.Write(encoded)
		if err != nil {
			return CommitConfirmation{}, fmt.Errorf("pgjobdb: export staged retirement report: %w", err)
		}
		if written != len(encoded) {
			return CommitConfirmation{}, io.ErrShortWrite
		}
	}
	digest := sha256.Sum256(encoded)
	return CommitConfirmation{SourceFormat: report.SourceFormat, TargetFormat: report.TargetFormat, ReportSHA256: hex.EncodeToString(digest[:]), MigrationFailureIDs: []string{}}, nil
}
