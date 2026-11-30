package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
	"github.com/segmentio/ksuid"
)

var _ jobdb.CellConfigurationAdmin = (*Runtime)(nil)

type configurationQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type cellConfigurations struct {
	db       *sql.DB
	projects jobdb.ProjectAdmission
	limits   jobdb.ConfigurationLimits
}

func initialCellConfiguration(key jobdb.CellKey) jobdb.ConfigurationSnapshot {
	scope, _ := json.Marshal([]string{"initial", "cell", key.TenantID, key.CellID})
	return jobdb.ConfigurationSnapshot{Revision: fmt.Sprintf("cfg-%x", sha256.Sum256(scope)), Values: map[string]json.RawMessage{}}
}

func readCellConfiguration(ctx context.Context, query configurationQueryer, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	var raw []byte
	err := query.QueryRowContext(ctx, `SELECT snapshot FROM pgjobdb.cell_configuration WHERE tenant_id=$1 AND cell_id=$2`, key.TenantID, key.CellID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return initialCellConfiguration(key), nil
	}
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	var snapshot jobdb.ConfigurationSnapshot
	if err := configuration.ReadJSON(bytes.NewReader(raw), len(raw), &snapshot); err != nil || snapshot.Values == nil || !configuration.ValidateRevision(snapshot.Revision) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrConfigurationFailed
	}
	return snapshot, nil
}

func (store cellConfigurations) ReadCellConfiguration(ctx context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	return readCellConfiguration(ctx, store.db, key)
}

func (runtime *Runtime) GetCellConfiguration(ctx context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	return runtime.cellConfigurations.admin(ctx, key, jobdb.TenantConfigurationRead, cellChange{})
}

func (runtime *Runtime) SetCellConfigurationValue(ctx context.Context, req jobdb.SetCellConfigurationValueRequest) (string, error) {
	snapshot, err := runtime.cellConfigurations.admin(ctx, req.CellKey, jobdb.TenantConfigurationSet, cellChange{req.Name, req.Value, req.ExpectedRevision})
	return snapshot.Revision, err
}

func (runtime *Runtime) RemoveCellConfigurationValue(ctx context.Context, req jobdb.RemoveCellConfigurationValueRequest) (string, error) {
	snapshot, err := runtime.cellConfigurations.admin(ctx, req.CellKey, jobdb.TenantConfigurationRemove, cellChange{req.Name, nil, req.ExpectedRevision})
	return snapshot.Revision, err
}

type cellChange struct {
	name     string
	value    json.RawMessage
	revision string
}

func (change cellChange) validate(limits jobdb.ConfigurationLimits, remove bool) error {
	if change.revision == "" {
		return jobdb.ErrConfigurationConditionRequired
	}
	if !configuration.ValidateRevision(change.revision) || change.name == "" || !utf8.ValidString(change.name) {
		return jobdb.ErrInvalidConfigurationRequest
	}
	if len(change.name)+len(change.value) > limits.MaxRequestBytes {
		return jobdb.ErrConfigurationTooLarge
	}
	if remove {
		return nil
	}
	if err := configuration.ValidateName(change.name, limits); err != nil {
		return err
	}
	return configuration.ValidateValue(change.value, limits)
}

func (store cellConfigurations) admin(ctx context.Context, key jobdb.CellKey, action jobdb.TenantConfigurationAction, change cellChange) (jobdb.ConfigurationSnapshot, error) {
	var empty jobdb.ConfigurationSnapshot
	if _, leased := cellstate.Lease(ctx); leased {
		return empty, jobdb.ErrConfigurationForbidden
	}
	if err := jobdb.AuthorizeTenantConfigurationAction(ctx, key.TenantID, action); err != nil {
		return empty, err
	}
	if configuration.ValidateTenant(key.TenantID) != nil || key.CellID == "" || !utf8.ValidString(key.CellID) {
		return empty, jobdb.ErrInvalidConfigurationRequest
	}
	ctx, cancel := context.WithTimeout(ctx, store.limits.ReadTimeout)
	defer cancel()
	write := action != jobdb.TenantConfigurationRead
	remove := action == jobdb.TenantConfigurationRemove
	if write {
		if err := jobdb.RequireProjectWrite(ctx, store.projects, key.TenantID); err != nil {
			return empty, configuration.SafeError(err)
		}
		if err := change.validate(store.limits, remove); err != nil {
			return empty, err
		}
	}
	tx, err := store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted, ReadOnly: !write})
	if err != nil {
		return empty, configuration.SafeError(err)
	}
	defer tx.Rollback()
	query := `SELECT 1 FROM pgjobdb.cells WHERE tenant_id=$1 AND cell_id=$2`
	if write {
		query += ` FOR NO KEY UPDATE`
	}
	var exists int
	if err := tx.QueryRowContext(ctx, query, key.TenantID, key.CellID).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
		return empty, jobdb.ErrCellNotFound
	} else if err != nil {
		return empty, configuration.SafeError(err)
	}
	current, err := readCellConfiguration(ctx, tx, key)
	if err != nil {
		return empty, err
	}
	if !write {
		if err := configuration.ValidateSnapshot(current, store.limits); err != nil {
			return empty, err
		}
		return current, nil
	}
	if current.Revision != change.revision {
		return empty, jobdb.ErrConfigurationRevisionMismatch
	}
	prior, present := current.Values[change.name]
	if remove {
		if !present {
			return current, nil
		}
		delete(current.Values, change.name)
	} else {
		if present {
			before, err := clientpayload.DigestWithLimit(prior, len(prior))
			if err != nil {
				return empty, jobdb.ErrConfigurationFailed
			}
			after, _ := clientpayload.DigestWithLimit(change.value, len(change.value))
			if before == after {
				return current, nil
			}
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, change.value); err != nil {
			return empty, jobdb.ErrInvalidConfigurationRequest
		}
		current.Values[change.name] = compact.Bytes()
	}
	current.Revision = "cfg-" + ksuid.New().String()
	if !remove {
		if err := configuration.ValidateSnapshot(current, store.limits); errors.Is(err, jobdb.ErrConfigurationReadTooLarge) {
			return empty, jobdb.ErrConfigurationTooLarge
		} else if err != nil {
			return empty, err
		}
	}
	raw, err := json.Marshal(current)
	if err != nil {
		return empty, jobdb.ErrConfigurationFailed
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO pgjobdb.cell_configuration(tenant_id,cell_id,snapshot) VALUES($1,$2,$3)
ON CONFLICT(tenant_id,cell_id) DO UPDATE SET snapshot=excluded.snapshot`, key.TenantID, key.CellID, raw); err != nil {
		return empty, configuration.SafeError(err)
	}
	if err := tx.Commit(); err != nil {
		return empty, configuration.SafeError(err)
	}
	return current, nil
}
