package integration_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb"
	"github.com/stretchr/testify/require"
)

func selectedPolicy(ctx context.Context, tenant string, permissions map[string]bool, cells map[string]bool) context.Context {
	ctx = jobdb.WithCellAuthority(ctx, jobdb.CellAuthority{Principal: "restricted", TenantID: tenant, Permissions: permissions, Cells: cells})
	return jobdb.WithPrimaryGoalSelectionAuthorizer(ctx, func(ctx context.Context, g jobdb.GoalKey, c jobdb.ResolvedCell) error {
		for _, permission := range []string{"goals.get", "goals.select-primary"} {
			if jobdb.AuthorizeCell(ctx, g.TenantId, c.CellID, permission) != nil {
				return jobdb.ErrPrimaryGoalSelectionForbidden
			}
		}
		return nil
	})
}

func TestObsoleteNativeSelectorCannotReplayPublishedJob(t *testing.T) {
	runDatabaseTest(t, func(ctx context.Context, db *sql.DB) {
		nativeExactJob(t, ctx, db, "seed")
		prep, publication := preparedExact(t, ctx, db, "selected", nil)
		_, err := pgjobdb.SubmitJob(ctx, db, publication)
		require.NoError(t, err)
		published, err := pgjobdb.PrepareJob(ctx, db, prep)
		require.NoError(t, err)
		require.True(t, published.Published)
		before := schedulerSnapshot(t, ctx, db)
		obsolete := prep
		obsolete.SelectedGoalID = "retired"
		publication.SelectedGoalID = "retired"
		policies := []struct {
			name, tenant string
			permissions  map[string]bool
			cells        map[string]bool
		}{
			{name: "read-only", tenant: "c2", permissions: map[string]bool{"goals.get": true}},
			{name: "submit-only", tenant: "c2", permissions: map[string]bool{"jobs.submit": true}},
			{name: "selection-without-access", tenant: "c2", permissions: map[string]bool{"jobs.submit": true, "goals.select-primary": true}},
			{name: "access-without-selection", tenant: "c2", permissions: map[string]bool{"jobs.submit": true, "goals.get": true}},
			{name: "other-tenant", tenant: "TqtggXyN1eGriOdDqH0R8ApQbbb", permissions: map[string]bool{"jobs.submit": true, "goals.get": true, "goals.select-primary": true}},
			{name: "other-cell", tenant: "c2", permissions: map[string]bool{"jobs.submit": true, "goals.get": true, "goals.select-primary": true}, cells: map[string]bool{"other": true}},
			{name: "previously-authorized", tenant: "c2", permissions: map[string]bool{"jobs.submit": true, "goals.get": true, "goals.select-primary": true}},
		}
		for _, policy := range policies {
			t.Run(policy.name, func(t *testing.T) {
				denied := selectedPolicy(ctx, policy.tenant, policy.permissions, policy.cells)
				p, err := pgjobdb.PrepareJob(denied, db, obsolete)
				require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				require.Nil(t, p.Receipt)
				_, err = pgjobdb.SubmitJob(denied, db, publication)
				require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				require.Equal(t, before, schedulerSnapshot(t, ctx, db))
			})
		}
		require.NoError(t, pgjobdb.DiscardJobPreparation(ctx, db, prep.Key))
		same, err := pgjobdb.PrepareJob(ctx, db, prep)
		require.NoError(t, err)
		require.Equal(t, published, same)
		require.Equal(t, before, schedulerSnapshot(t, ctx, db))
	})
}
