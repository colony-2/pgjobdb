package installer

import (
	"context"
	"database/sql"
	"fmt"

	pgsql "github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/installation"
)

const FormatVersion = installation.FormatVersion

// Installer applies and verifies the pgjobdb schema.
type Installer struct {
	DB     *sql.DB
	Schema string
}

// Apply initializes empty storage or verifies an existing format-18 database.
func (i Installer) Apply(ctx context.Context) error { return i.apply(ctx, false) }

// Initialize requires empty storage, even if an existing installation is valid.
func (i Installer) Initialize(ctx context.Context) error { return i.apply(ctx, true) }

func (i Installer) apply(ctx context.Context, freshOnly bool) error {
	tx, err := i.begin(ctx, false)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, installation.LockSQL); err != nil {
		return err
	}
	if freshOnly {
		if err := installation.RequireFresh(ctx, tx); err != nil {
			return err
		}
	} else {
		fresh, err := installation.Inspect(ctx, tx)
		if err != nil {
			return err
		}
		if !fresh {
			if err := tx.Rollback(); err != nil {
				return err
			}
			return i.Verify(ctx)
		}
	}
	if err := executeProgram(ctx, tx, pgsql.TransactionSQL); err != nil {
		return fmt.Errorf("pgjobdb: initialize format 18: %w", err)
	}
	if err := VerifyTransaction(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// Verify checks the existing format-18 scheduler in one read-only snapshot.
func (i Installer) Verify(ctx context.Context) error {
	tx, err := i.begin(ctx, true)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return VerifyTransaction(ctx, tx)
}

// VerifyTransaction validates the scheduler and applicable project evidence in
// the caller's snapshot. Mutating maintenance must also exclude writers.
func VerifyTransaction(ctx context.Context, tx *sql.Tx) error {
	if ctx == nil || tx == nil {
		return fmt.Errorf("pgjobdb: context and transaction are required")
	}
	fresh, err := installation.Inspect(ctx, tx)
	if err != nil {
		return err
	}
	if fresh {
		return fmt.Errorf("pgjobdb: format 18 installation has not been initialized")
	}
	return validateFormat18(ctx, tx)
}

func (i Installer) begin(ctx context.Context, readOnly bool) (*sql.Tx, error) {
	if i.DB == nil {
		return nil, fmt.Errorf("pgjobdb: installer DB is nil")
	}
	if ctx == nil {
		return nil, fmt.Errorf("pgjobdb: context is nil")
	}
	if err := i.validateSchemaName(); err != nil {
		return nil, err
	}
	level := sql.LevelReadCommitted
	if readOnly {
		level = sql.LevelRepeatableRead
	}
	return i.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: readOnly, Isolation: level})
}

func (i Installer) validateSchemaName() error {
	schema := i.schemaName()
	if len(schema) == 0 || len(schema) > 63 {
		return fmt.Errorf("pgjobdb: invalid schema name %q", schema)
	}
	for offset, char := range schema {
		if (char >= 'a' && char <= 'z') || char == '_' ||
			(offset > 0 && char >= '0' && char <= '9') {
			continue
		}
		return fmt.Errorf("pgjobdb: invalid schema name %q", schema)
	}
	if schema != "pgjobdb" {
		return fmt.Errorf("pgjobdb: unsupported schema %q; use pgjobdb on a new empty database", schema)
	}
	return nil
}

func (i Installer) schemaName() string {
	if i.Schema == "" {
		return "pgjobdb"
	}
	return i.Schema
}
