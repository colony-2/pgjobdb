package integration_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	chapterpostgres "github.com/colony-2/jobdb/pkg/jobdb/chapterstore/postgres"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	schemapostgres "github.com/colony-2/jobdb/pkg/jobdb/schemastore/postgres"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/internal/chapterlog"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/internal/runtimeadapter"
	"github.com/stretchr/testify/require"
)

type noRetainedConfigScheduler struct {
	runtimecore.Scheduler
	want     jobdb.CellKey
	omitted  atomic.Int64
	observed atomic.Bool
}

func (scheduler *noRetainedConfigScheduler) GetJob(ctx context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	job, err := scheduler.Scheduler.GetJob(ctx, key)
	if err == nil {
		if job.Cell.CellID == scheduler.want.CellID && job.JobKey.TenantId == scheduler.want.TenantID {
			scheduler.observed.Store(true)
		}
		scheduler.omitted.Add(1)
		job.Cell.CellID = ""
	}
	return job, err
}

type forbiddenLocalConfigRead struct{ calls atomic.Int64 }

func (local *forbiddenLocalConfigRead) ReadCellConfiguration(context.Context, jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	local.calls.Add(1)
	return jobdb.ConfigurationSnapshot{}, jobdb.ErrConfigurationFailed
}

type noRetainedConfigRuntime struct {
	*pgruntime.Runtime
	reader *runtimecore.Runtime
}

func (backend noRetainedConfigRuntime) GetConfiguration(ctx context.Context, req jobdb.GetConfigurationRequest) (jobdb.ConfigurationSnapshot, error) {
	return backend.reader.GetConfiguration(ctx, req)
}

func (backend noRetainedConfigRuntime) GetJobLease(ctx context.Context, req jobdb.GetJobLeaseRequest) (jobdb.ExecutionLease, error) {
	return backend.reader.GetJobLease(ctx, req)
}

func TestPostgresCellConfigurationNoRetainedCellID(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	for _, transport := range configTransports {
		t.Run(transport.name, func(t *testing.T) {
			ctx := configAuthorization(celltest.Context(t.Context()), "verified")
			dsn := newDSN(t)
			blob := "blobfs://" + t.TempDir()
			backend := openConfigurationRuntime(t, dsn, pgruntime.Config{BlobStoreURI: blob})
			cell := newConfigCell(t, backend, ctx, configurationTenant, "fallback")
			key := configCellKey(cell)
			configSetTenant(t, ctx, backend, key.TenantID, "setting", `"tenant-test-value"`)
			configSet(t, ctx, backend, key, "setting", privateConfigValue)
			tenant, err := backend.GetTenantConfiguration(ctx, key.TenantID)
			require.NoError(t, err)
			job := configJob(t, backend, ctx, cell, "no-retained-cell-id")

			db := configOpenDB(t, dsn)
			control := projects.NewControl(db, nil)
			chapters, err := chapterlog.New(ctx, db, chapterpostgres.Config{Projects: control, BlobStoreURI: blob})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, chapters.Close(context.Background())) })
			schemas, err := schemapostgres.NewSQLDB(ctx, db, control)
			require.NoError(t, err)
			tenantStore, err := configuration.NewSQLStore(ctx, db, configuration.Postgres, control)
			require.NoError(t, err)
			scheduler := &noRetainedConfigScheduler{Scheduler: runtimeadapter.Scheduler{DB: db, Chapters: chapters}, want: key}
			local := &forbiddenLocalConfigRead{}
			reader, err := runtimecore.NewRuntime(runtimecore.Config{Projects: control, Scheduler: scheduler, Chapters: chapters,
				Schemas: schemas, Configurations: tenantStore, CellConfigurations: local})
			require.NoError(t, err)
			endpoint := transport.open(t, noRetainedConfigRuntime{Runtime: backend, reader: reader})
			lease := configLease(t, endpoint, ctx, job, "", time.Minute)
			before := scheduler.omitted.Load()
			snapshot, err := lease.GetConfiguration(ctx)
			require.NoError(t, err)
			require.Equal(t, tenant, snapshot)
			require.True(t, scheduler.observed.Load(), "real scheduler returned the immutable owning cell ID")
			require.GreaterOrEqual(t, scheduler.omitted.Load()-before, int64(2), "validation reads real scheduler storage before and after reading configuration")
			if endpoint.server != nil {
				endpoint.checkHTTP(t, job, lease, configToken(lease), 200, &tenant)
			}
			require.Zero(t, local.calls.Load(), "no retained ID must skip the local layer")
		})
	}
}

type configLeaseRead struct {
	snapshot jobdb.ConfigurationSnapshot
	status   int
	headers  http.Header
	body     []byte
	err      error
}

func configBlockRead(t *testing.T, db *sql.DB, table string) (*sql.Tx, int) {
	t.Helper()
	blocker, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = blocker.Rollback() })
	var pid int
	require.NoError(t, blocker.QueryRowContext(t.Context(), `SELECT pg_backend_pid()`).Scan(&pid))
	_, err = blocker.ExecContext(t.Context(), `LOCK TABLE `+table+` IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	return blocker, pid
}

func configAwaitBlockedRead(t *testing.T, db *sql.DB, blocker int, relation string, result <-chan configLeaseRead) {
	t.Helper()
	deadline, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	for {
		var blocked bool
		err := db.QueryRowContext(deadline, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
WHERE wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid)) AND query LIKE '%'||$2||'%')`, blocker, "SELECT snapshot FROM "+relation).Scan(&blocked)
		require.NoError(t, err, "snapshot read did not wait on the expected PostgreSQL session")
		if blocked {
			return
		}
		select {
		case early := <-result:
			t.Fatalf("read returned before the PostgreSQL barrier: %v (HTTP %d)", early.err, early.status)
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func TestPostgresCellConfigurationLeaseDenials(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	for _, transport := range configTransports {
		t.Run(transport.name, func(t *testing.T) {
			dsn := newDSN(t)
			backend := openConfigurationRuntime(t, dsn, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir(), ConfigurationLimits: jobdb.ConfigurationLimits{ReadTimeout: 12 * time.Second}})
			db := configOpenDB(t, dsn)
			independent := configOpenDB(t, dsn)
			endpoint := transport.open(t, backend)
			ctx := configAuthorization(celltest.Context(t.Context()), "verified")
			cell := newConfigCell(t, endpoint, ctx, configurationTenant, "denials")
			configSetTenant(t, ctx, endpoint.tenant, cell.TenantID, "tenant", `"tenant-test-value"`)
			configSet(t, ctx, endpoint.admin, configCellKey(cell), "local", privateConfigValue)
			assertLost := func(t *testing.T, key jobdb.JobKey, lease jobdb.ExecutionLease) {
				t.Helper()
				result, err := lease.GetConfiguration(ctx)
				require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
				require.Empty(t, result)
				if endpoint.server != nil {
					endpoint.checkHTTP(t, key, lease, configToken(lease), 409, nil)
				}
			}
			markLost := func(t *testing.T, key jobdb.JobKey) {
				t.Helper()
				timeout, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				var changed bool
				err := independent.QueryRowContext(timeout, `SELECT pgjobdb.cancel_native_job($1,$2,'operator','configuration test cancellation')`, key.TenantId, key.JobId).Scan(&changed)
				require.NoError(t, err)
				require.True(t, changed)
			}
			t.Run("expired", func(t *testing.T) {
				key := configJob(t, endpoint, ctx, cell, "expired")
				lease := configLease(t, endpoint, ctx, key, "", time.Second)
				expiring, ok := lease.(interface{ LeaseExpiry() time.Time })
				require.True(t, ok)
				require.False(t, expiring.LeaseExpiry().IsZero())
				wait := time.Until(expiring.LeaseExpiry())
				require.Less(t, wait, 3*time.Second, "fixture must use a short expiry")
				time.Sleep(wait + 20*time.Millisecond)
				assertLost(t, key, lease)
			})
			t.Run("lost", func(t *testing.T) {
				key := configJob(t, endpoint, ctx, cell, "lost")
				lease := configLease(t, endpoint, ctx, key, "", time.Minute)
				markLost(t, key)
				assertLost(t, key, lease)
			})
			for _, tc := range []struct {
				name, table, relation string
				expire                bool
			}{
				{"loss_during_tenant_read", "public.jobdb_configuration", "jobdb_configuration", false},
				{"loss_during_cell_read", "pgjobdb.cell_configuration", "pgjobdb.cell_configuration", false},
				{"expiry_during_read", "pgjobdb.cell_configuration", "pgjobdb.cell_configuration", true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					key := configJob(t, endpoint, ctx, cell, tc.name)
					duration := time.Minute
					if tc.expire {
						duration = 4 * time.Second
					}
					lease := configLease(t, endpoint, ctx, key, "", duration)
					blocker, pid := configBlockRead(t, db, tc.table)
					readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					result := make(chan configLeaseRead, 1)
					go func() {
						var outcome configLeaseRead
						if endpoint.server == nil {
							outcome.snapshot, outcome.err = lease.GetConfiguration(readCtx)
						} else {
							outcome.status, outcome.headers, outcome.body, outcome.err = endpoint.raw(readCtx, http.MethodGet, endpoint.leaseURL(key, lease), "", "", configToken(lease))
						}
						result <- outcome
					}()
					configAwaitBlockedRead(t, independent, pid, tc.relation, result)
					if !tc.expire {
						markLost(t, key)
						require.NoError(t, blocker.Rollback())
					}
					select {
					case got := <-result:
						if endpoint.server == nil {
							require.ErrorIs(t, got.err, jobdb.ErrExecutionLeaseLost)
							require.Empty(t, got.snapshot)
						} else {
							require.NoError(t, got.err)
							require.Equal(t, 409, got.status, "%s", got.body)
							require.Equal(t, "no-store", got.headers.Get("Cache-Control"))
							assertConfigDenied(t, got.headers, got.body)
						}
					case <-readCtx.Done():
						t.Fatal("blocked configuration request did not resolve with lease loss")
					}
					if tc.expire {
						require.NoError(t, blocker.Rollback())
					}
					assertLost(t, key, lease)
				})
			}
			if endpoint.server != nil {
				t.Run("delegated", func(t *testing.T) {
					key := configJob(t, endpoint, ctx, cell, "delegated")
					lease := configLease(t, endpoint, ctx, key, "", time.Minute)
					delegated, err := endpoint.ConsumerRuntime.(jobdb.LeaseDelegator).CreateDelegation(ctx, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{Read: &jobdb.DelegationChapters{Any: true}}})
					require.NoError(t, err)
					result, err := delegated.GetConfiguration(ctx)
					require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
					require.Empty(t, result)
					endpoint.checkHTTP(t, key, lease, configToken(delegated), 403, nil)
				})
			}
		})
	}
}

func TestPostgresCellConfigurationPersistence(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	for _, scenario := range []string{"reopen", "last_removal", "race_initial", "race_existing"} {
		t.Run(scenario, func(t *testing.T) {
			dsn := newDSN(t)
			ctx := configAuthorization(celltest.Context(t.Context()), "verified")
			cfg := pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir(), ConfigurationLimits: jobdb.ConfigurationLimits{ReadTimeout: 8 * time.Second}}
			writer := openConfigurationRuntime(t, dsn, cfg)
			other := openConfigurationRuntime(t, dsn, cfg)
			cell := newConfigCell(t, writer, ctx, configurationTenant, "persistence")
			key := configCellKey(cell)
			initial, err := writer.GetCellConfiguration(ctx, key)
			require.NoError(t, err)
			before, err := other.GetCellConfiguration(ctx, key)
			require.NoError(t, err)
			require.Equal(t, initial, before)
			wantRevision := initial.Revision
			wantValue := `12345678901234567890.123456789`
			if scenario != "race_initial" {
				wantRevision = configSet(t, ctx, writer, key, "value", wantValue)
				current, err := other.GetCellConfiguration(ctx, key)
				require.NoError(t, err)
				require.Equal(t, wantRevision, current.Revision)
				require.Equal(t, wantValue, string(current.Values["value"]))
			}
			if scenario == "last_removal" {
				wantRevision = configRemove(t, ctx, other, key, "value", wantRevision)
				require.NotEqual(t, initial.Revision, wantRevision)
				wantValue = ""
			}
			if scenario == "race_initial" || scenario == "race_existing" {
				type writeResult struct {
					revision, value string
					err             error
				}
				results := make(chan writeResult, 2)
				ready := make(chan struct{}, 2)
				start := make(chan struct{})
				expected := wantRevision
				for index, runtime := range []*pgruntime.Runtime{writer, other} {
					go func() {
						value := fmt.Sprintf(`"winner-%d"`, index)
						ready <- struct{}{}
						<-start
						revision, err := runtime.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, ExpectedRevision: expected, Name: "value", Value: []byte(value)})
						results <- writeResult{revision, value, err}
					}()
				}
				<-ready
				<-ready
				close(start)
				wins := 0
				for range 2 {
					result := <-results
					if result.err == nil {
						wins++
						wantRevision, wantValue = result.revision, result.value
					} else {
						require.ErrorIs(t, result.err, jobdb.ErrConfigurationRevisionMismatch)
					}
				}
				require.Equal(t, 1, wins)
				require.NotEqual(t, expected, wantRevision)
			}
			require.NoError(t, writer.Close(ctx))
			require.NoError(t, other.Close(ctx))
			reopened := openConfigurationRuntime(t, dsn, cfg)
			actual, err := reopened.GetCellConfiguration(ctx, key)
			require.NoError(t, err)
			require.Equal(t, wantRevision, actual.Revision)
			if wantValue == "" {
				require.Empty(t, actual.Values)
				_, err := reopened.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, ExpectedRevision: initial.Revision, Name: "value", Value: []byte(`false`)})
				require.ErrorIs(t, err, jobdb.ErrConfigurationRevisionMismatch)
			} else {
				require.Len(t, actual.Values, 1)
				require.Equal(t, wantValue, string(actual.Values["value"]))
			}
		})
	}
}
