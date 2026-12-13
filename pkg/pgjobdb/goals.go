package pgjobdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/lib/pq"
)

// JobPreparation durably identifies a submission before history is prepared.
type JobPreparation struct {
	Cell, CellRepo, ParentJobID string
	Target                      jobdb.ResolvedCell
	Key                         jobdb.JobKey
	RequestID                   string
	PriorJobID                  string
	ShareGoal                   bool
	SelectedGoalID              string
	Descriptor                  string
	Dependencies                []jobdb.Dependency
}

// PreparedJob identifies a reserved destination and whether it has been published.
type PreparedJob struct {
	Target    jobdb.ResolvedCell
	Key       jobdb.JobKey
	GoalID    string
	Published bool
	Receipt   *jobdb.JobHandle
}

func goalError(err error) error {
	err = projectError(err)
	var pg *pq.Error
	if !errors.As(err, &pg) {
		return err
	}
	var cause error
	switch pg.Code {
	case "JCC01":
		cause = jobdb.ErrCellConflict
	case "JCN01":
		cause = jobdb.ErrCellNotFound
	case "JCR01":
		cause = jobdb.ErrCellRetired
	case "JCM01":
		cause = jobdb.ErrCellRepoMismatch
	case "JGN01":
		cause = jobdb.ErrGoalNotFound
	case "JJN01":
		cause = jobdb.ErrJobNotFound
	case "JGF01":
		cause = jobdb.ErrGoalConflict
	case "JGI01":
		cause = jobdb.ErrInvalidDependency
	case "JGW01":
		cause = jobdb.ErrDependencyWaitNotFound
	case "JGW02":
		cause = jobdb.ErrDependencyWaitConflict
	case "JGC01":
		cause = jobdb.ErrDependencyCycle
	case "JGM01":
		return jobdb.NewExistingJobMismatchError(pg.Message)
	default:
		return err
	}
	return fmt.Errorf("%w: %s", cause, pg.Message)
}
func goalQuery[T any](ctx context.Context, db DB, query string, args ...any) (out T, err error) {
	if err = validateDB(ctx, db); err != nil {
		return
	}
	var raw []byte
	if err = db.QueryRowContext(ctx, query, args...).Scan(&raw); err != nil {
		return out, goalError(err)
	}
	err = json.Unmarshal(raw, &out)
	// PostgreSQL emits +00:00, which Go may decode as time.Local. Normalize
	// public timestamps so snapshots remain identical through history/HTTP codecs.
	normalizeFailure := func(f *jobdb.GoalFailure) {
		if f != nil {
			f.FailedAt = f.FailedAt.UTC()
		}
	}
	switch v := any(&out).(type) {
	case *jobdb.GoalInfo:
		v.CreatedAt = v.CreatedAt.UTC()
		v.UpdatedAt = v.UpdatedAt.UTC()
		if v.ClosedAt != nil {
			u := v.ClosedAt.UTC()
			v.ClosedAt = &u
		}
		normalizeFailure(v.Failure)
	case *jobdb.DependencyWaitInfo:
		if v.Deadline != nil {
			u := v.Deadline.UTC()
			v.Deadline = &u
		}
	}
	return
}

// PrepareJob reserves stable identities before chapter preparation.
func prepareJob(ctx context.Context, db DB, req JobPreparation) (PreparedJob, error) {
	if strings.TrimSpace(req.Key.TenantId) == "" || req.Descriptor == "" || (req.RequestID != "" && strings.TrimSpace(req.RequestID) == "") {
		return PreparedJob{}, jobdb.ErrInvalidDependency
	}
	if err := jobdb.ValidateDependencies(req.Dependencies); err != nil {
		return PreparedJob{}, err
	}
	deps := req.Dependencies
	if deps == nil {
		deps = []jobdb.Dependency{}
	}
	raw, err := json.Marshal(deps)
	if err != nil {
		return PreparedJob{}, err
	}
	query := `SELECT pgjobdb.prepare_job($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`
	args := []any{req.Key.TenantId, nilIfBlank(req.Key.JobId), nilIfBlank(req.RequestID), nilIfBlank(req.PriorJobID), req.ShareGoal, req.Descriptor, string(raw), req.Cell, req.CellRepo, req.Target.CellID, req.Target.Cell, req.Target.CellRepo, req.ParentJobID}
	if req.SelectedGoalID != "" {
		query = `SELECT pgjobdb.prepare_job($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`
		args = append(args, req.SelectedGoalID)
	}
	return goalQuery[PreparedJob](ctx, db, query, args...)
}

// GetGoal returns an unsupported error without reading retained evidence.
func GetGoal(context.Context, DB, jobdb.GoalKey) (jobdb.GoalInfo, error) {
	return jobdb.GoalInfo{}, jobdb.ErrJobGoalSemanticsUnsupported
}

// FailGoal returns an unsupported error without accessing the database.
func FailGoal(context.Context, DB, jobdb.FailGoalRequest) (jobdb.GoalInfo, error) {
	return jobdb.GoalInfo{}, jobdb.ErrJobGoalSemanticsUnsupported
}

// GetDependencyWait reads retained bindings and projects expired deadlines without writes.
func GetDependencyWait(ctx context.Context, db DB, key jobdb.DependencyWaitKey) (jobdb.DependencyWaitInfo, error) {
	if err := key.JobKey.Validate(); err != nil {
		return jobdb.DependencyWaitInfo{}, fmt.Errorf("%w: %v", jobdb.ErrInvalidDependency, err)
	}
	if key.WaitID == "" {
		return jobdb.DependencyWaitInfo{}, jobdb.ErrInvalidDependency
	}
	if err := jobdb.AuthorizeDependencyRead(ctx, key.JobKey); err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	if err := validateDB(ctx, db); err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	var raw []byte
	err := db.QueryRowContext(ctx, `SELECT pgjobdb.dependency_wait_info($1,$2,$3)
	 FROM pgjobdb.job_facts WHERE tenant_id=$1 AND job_id=$2 AND hidden_at IS NULL`, key.JobKey.TenantId, key.JobKey.JobId, key.WaitID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return jobdb.DependencyWaitInfo{}, jobdb.ErrJobNotFound
	}
	if err != nil {
		return jobdb.DependencyWaitInfo{}, goalError(err)
	}
	return exactWaitProjection(ctx, raw)
}
