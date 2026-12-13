package projects

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/projectstorage"
)

type SupersessionOptions struct {
	RuntimeRole string
}

type SupersessionReceipt = projectstorage.SupersessionReceipt

func EnableSupersession(ctx context.Context, db *sql.DB, report io.Writer, options SupersessionOptions) (SupersessionReceipt, error) {
	var receipt SupersessionReceipt
	if err := jobdb.RequireProjectAdministration(ctx); err != nil {
		return receipt, err
	}
	if report == nil {
		return receipt, fmt.Errorf("staged supersession report writer is required")
	}
	tx, err := begin(ctx, db, false)
	if err != nil {
		return receipt, err
	}
	defer tx.Rollback()
	var locked bool
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended('pgjobdb.installation',0))`).Scan(&locked); err != nil {
		return receipt, err
	}
	if !locked {
		return receipt, fmt.Errorf("another installer holds the installation lock")
	}
	if _, err = tx.ExecContext(ctx, `SET LOCAL synchronous_commit=on`); err != nil {
		return receipt, err
	}
	if err = installer.FenceInstallation(ctx, tx); err != nil {
		return receipt, err
	}
	if err = installer.VerifyTransaction(ctx, tx); err != nil {
		return receipt, err
	}
	if err = projectstorage.Verify(ctx, tx); err != nil {
		return receipt, err
	}
	receipt, err = projectstorage.InstallSupersession(ctx, tx, options.RuntimeRole)
	if err != nil {
		return receipt, err
	}
	staged, err := json.MarshalIndent(struct {
		Committed bool                `json:"committed"`
		Receipt   SupersessionReceipt `json:"receipt"`
	}{Receipt: receipt}, "", "  ")
	if err != nil {
		return receipt, err
	}
	staged = append(staged, '\n')
	if written, err := report.Write(staged); err != nil {
		return receipt, err
	} else if written != len(staged) {
		return receipt, io.ErrShortWrite
	}
	if err = tx.Commit(); err != nil {
		return receipt, fmt.Errorf("supersession commit uncertain; verify the retained installation before retry: %w", err)
	}
	return receipt, nil
}

func inspectSupersession(ctx context.Context, tx *sql.Tx, in *Inventory, projectInstalled bool) error {
	enabled, err := projectstorage.VerifySupersession(ctx, tx)
	if err != nil || !enabled {
		return err
	}
	if !projectInstalled {
		return fmt.Errorf("supersession storage requires a valid project installation")
	}
	var raw []byte
	if err = tx.QueryRowContext(ctx, `SELECT jsonb_build_object(
		'contract',(SELECT contract FROM pgjobdb_supersession.installation),
		'handoffs',(SELECT jsonb_agg(to_jsonb(h) ORDER BY tenant_id COLLATE "C",successor_id COLLATE "C") FROM pgjobdb_supersession.handoffs h),
		'links',(SELECT jsonb_agg(to_jsonb(l) ORDER BY tenant_id COLLATE "C",predecessor_id COLLATE "C") FROM pgjobdb_supersession.links l))`).Scan(&raw); err != nil {
		return err
	}
	in.SupersessionSHA256 = projectstorage.Digest(raw)
	return nil
}
