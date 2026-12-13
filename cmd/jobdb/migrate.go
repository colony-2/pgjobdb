package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/spf13/cobra"
)

// syncedReport makes durable evidence a prerequisite of the database commit.
// O_EXCL at creation preserves prior cutover reports, including uncertain ones.
type syncedReport struct{ *os.File }

func (w syncedReport) Write(data []byte) (int, error) {
	n, err := w.File.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err == nil {
		err = w.File.Sync()
	}
	return n, err
}

func newMigrationCmd(migrate bool) *cobra.Command {
	var dsn, reportPath string
	var timeout time.Duration
	name, description := "check-migrate", fmt.Sprintf("Inspect an explicit database for offline migration to format %d", installer.FormatVersion)
	if migrate {
		name, description = "migrate", fmt.Sprintf("Convert an explicit offline database to format %d with a durable staged report", installer.FormatVersion)
	}
	cmd := &cobra.Command{Use: name, Short: description, Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if strings.TrimSpace(dsn) == "" {
			return fmt.Errorf("--postgres-dsn is required explicitly")
		}
		if migrate && strings.TrimSpace(reportPath) == "" {
			return fmt.Errorf("--report-file is required")
		}
		if migrate {
			return fmt.Errorf("migration requires a verified offline admission controller for PostgreSQL and the shared store")
		}
		ctx, cancel := context.WithTimeout(cmd.Context(), timeout)
		defer cancel()
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			return fmt.Errorf("open migration database: invalid database configuration")
		}
		defer db.Close()
		if err = db.PingContext(ctx); err != nil {
			return fmt.Errorf("connect to migration database failed")
		}
		install := installer.Installer{DB: db}
		inventory, err := install.CheckGoalRetirement(ctx)
		if err != nil {
			return fmt.Errorf("inspect migration: %s", strings.ReplaceAll(err.Error(), dsn, "[database]"))
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(inventory)
	}}
	cmd.Flags().StringVar(&dsn, "postgres-dsn", "", "explicit PostgreSQL database to inspect or migrate")
	cmd.Flags().DurationVar(&timeout, "timeout", 10*time.Minute, "maximum offline migration time")
	if migrate {
		cmd.Flags().StringVar(&reportPath, "report-file", "", "new staged evidence file; written and synced before commit")
	}
	return cmd
}
