package projectstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
)

const leaseActivityFormat = 16

func schedulerFormat(ctx context.Context, q Queryer) (int, error) {
	var format int
	err := q.QueryRowContext(ctx, `SELECT format_version FROM pgjobdb.installation WHERE name='pgjobdb'`).Scan(&format)
	return format, err
}

const schedulerClockCheck = `SELECT count(*)=1 AND count(*) FILTER (WHERE
 p.pronargs=0 AND p.prokind='f' AND p.prorettype='pg_catalog.timestamptz'::regtype AND NOT p.proretset
 AND l.lanname='sql' AND p.provolatile='v' AND NOT p.proisstrict AND NOT p.prosecdef
 AND NOT p.proleakproof AND p.proparallel='u' AND p.proconfig IS NULL
 AND p.prosrc=' SELECT clock_timestamp(); ' AND p.prosqlbody IS NULL)=1
 FROM pg_proc p JOIN pg_language l ON l.oid=p.prolang
 WHERE p.pronamespace='pgjobdb'::regnamespace AND p.proname='scheduler_now'`

const schedulerClockError = "pgjobdb: missing or altered scheduler clock pgjobdb.scheduler_now()"

func VerifySchedulerClock(ctx context.Context, q Queryer) error {
	var valid bool
	err := q.QueryRowContext(ctx, schedulerClockCheck).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return fmt.Errorf("%s", schedulerClockError)
	}
	return nil
}

func historicalStructure(receipt Receipt, priorStructure sql.NullString, format int) (string, bool) {
	if format < 13 || format >= leaseActivityFormat || receipt.SchedulerFormat != 0 || (format == 13 && priorStructure.Valid) {
		return "", false
	}
	digest := receipt.Structure
	if priorStructure.Valid {
		digest = priorStructure.String
	}
	value, err := hex.DecodeString(digest)
	return digest, err == nil && len(value) == sha256.Size
}

func upgradeBinding(source, target int, receipt, sourceStructure, targetStructure string) string {
	return Digest([]byte(fmt.Sprintf("pgjobdb.scheduler-upgrade\n%d\n%d\n%s\n%s\n%s", source, target, receipt, sourceStructure, targetStructure)))
}

func expectedSchedulerStructure(ctx context.Context, q Queryer, receipt Receipt, receiptBytes []byte, format int, certified bool, priorStructure sql.NullString) (string, error) {
	want, historical := historicalStructure(receipt, priorStructure, format)
	switch {
	case historical && !certified:
	case format == leaseActivityFormat && receipt.SchedulerFormat == leaseActivityFormat && !certified && !priorStructure.Valid:
		want = receipt.Structure
	case format == leaseActivityFormat && receipt.SchedulerFormat == 0 && certified:
		var source, target int
		var originalReceipt, originalStructure, binding string
		err := q.QueryRowContext(ctx, `SELECT source_format,target_format,source_receipt_sha256,source_structure_sha256,target_structure_sha256,binding_sha256 FROM pgjobdb.project_scheduler_upgrade WHERE singleton=1`).Scan(&source, &target, &originalReceipt, &originalStructure, &want, &binding)
		expectedSource, validSource := historicalStructure(receipt, priorStructure, source)
		if err != nil || !validSource || target != leaseActivityFormat || originalReceipt != Digest(receiptBytes) || originalStructure != expectedSource || binding != upgradeBinding(source, target, originalReceipt, originalStructure, want) {
			return "", fmt.Errorf("invalid project scheduler upgrade certification")
		}
	default:
		return "", fmt.Errorf("missing or unexpected project scheduler upgrade certification for format %d", format)
	}
	return want, nil
}

func verifySchedulerBinding(ctx context.Context, q Queryer, receipt Receipt, receiptBytes []byte, format int, certified bool, priorStructure sql.NullString) error {
	want, err := expectedSchedulerStructure(ctx, q, receipt, receiptBytes, format, certified, priorStructure)
	if err != nil {
		return err
	}
	return verifyStructure(ctx, q, format, want)
}

func verifyStructure(ctx context.Context, q Queryer, format int, want string) error {
	got, err := structure(ctx, q, format)
	if err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("project storage definitions or guard bindings changed")
	}
	return nil
}
