package integration_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/internal/projectgate"
	"github.com/stretchr/testify/require"
)

const (
	configurationTenant = "c2"
	otherConfigTenant   = "TqtggXyN1eGriOdDqH0R8ApQbbb"
	privateConfigValue  = `"local-test-value"`
)

type configTransport struct {
	name, family string
	signed       bool
}

var configTransports = []configTransport{
	{name: "direct"},
	{name: "consumer/tenant", family: "tenants"},
	{name: "consumer/project", family: "projects"},
	{name: "consumer_options/tenant", family: "tenants", signed: true},
	{name: "consumer_options/project", family: "projects", signed: true},
}

type configPrincipalKey struct{}

func configAuthorization(ctx context.Context, principal string) context.Context {
	ctx = context.WithValue(ctx, configPrincipalKey{}, principal)
	if principal == "project" {
		return projectfixture.Context(ctx)
	}
	if principal == "cell" {
		return jobdb.WithCellAuthority(ctx, jobdb.CellAuthority{TenantID: configurationTenant, Principal: "cell-admin", Permissions: map[string]bool{"cells.update": true}})
	}
	return jobdb.WithTenantConfigurationPolicy(ctx, func(tenant string, action jobdb.TenantConfigurationAction) bool {
		switch principal {
		case "verified":
			return tenant == configurationTenant || tenant == otherConfigTenant
		case "other":
			return tenant == otherConfigTenant
		case "read":
			return tenant == configurationTenant && action == jobdb.TenantConfigurationRead
		case "set":
			return tenant == configurationTenant && action == jobdb.TenantConfigurationSet
		default:
			return false
		}
	})
}

type configPolicyTransport struct{ http.RoundTripper }

func (transport configPolicyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	if principal, ok := req.Context().Value(configPrincipalKey{}).(string); ok {
		request.Header.Set("X-Test-Config-Principal", principal)
	}
	return transport.RoundTripper.RoundTrip(request)
}

type configEndpoint struct {
	jobdb.ConsumerRuntime
	admin  jobdb.CellConfigurationAdmin
	tenant jobdb.ConfigurationAdmin
	server *httptest.Server
	family string
}

func (transport configTransport) open(t *testing.T, backend jobdb.ConsumerRuntime) configEndpoint {
	t.Helper()
	endpoint := configEndpoint{ConsumerRuntime: backend, family: transport.family}
	if transport.family != "" {
		var handler http.Handler
		if transport.signed {
			var err error
			handler, err = remote.NewConsumerServerWithOptions(backend, remote.ServerOptions{
				LeaseTokenSigningKey: []byte("test-only-config-signing-key-at-least-32-bytes"),
				LeaseTokenAudience:   "pgjobdb-cell-config-test",
			})
			require.NoError(t, err)
		} else {
			handler = remote.NewConsumerServer(backend)
		}
		endpoint.server = httptest.NewServer(selectionTestHandler(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			ctx := req.Context()
			if principal := req.Header.Get("X-Test-Config-Principal"); principal != "" {
				ctx = configAuthorization(ctx, principal)
			}
			handler.ServeHTTP(w, req.WithContext(ctx))
		}))))
		t.Cleanup(endpoint.server.Close)
		client := *endpoint.server.Client()
		client.Transport = configPolicyTransport{client.Transport}
		construct := remote.New
		if transport.family == "projects" {
			construct = remote.NewProjectRuntime
		}
		remoteRuntime, err := construct(endpoint.server.URL, &client)
		require.NoError(t, err)
		endpoint.ConsumerRuntime = remoteRuntime
	}
	endpoint.admin = endpoint.ConsumerRuntime.(jobdb.CellConfigurationAdmin)
	endpoint.tenant = endpoint.ConsumerRuntime.(jobdb.ConfigurationAdmin)
	return endpoint
}

func (endpoint configEndpoint) raw(ctx context.Context, method, path, body, principal, token string, tags ...string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, endpoint.server.URL+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if principal != "" {
		req.Header.Set("X-Test-Config-Principal", principal)
	}
	if token != "" {
		req.Header.Set("X-JobDB-Lease-Token", token)
	}
	for _, tag := range tags {
		req.Header.Add("If-Match", tag)
	}
	res, err := endpoint.server.Client().Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer res.Body.Close()
	payload, err := io.ReadAll(res.Body)
	return res.StatusCode, res.Header, payload, err
}

func (endpoint configEndpoint) cellURL(key jobdb.CellKey) string {
	return fmt.Sprintf("/v1/%s/%s/cells/%s/configuration", endpoint.family, key.TenantID, key.CellID)
}

func (endpoint configEndpoint) leaseURL(key jobdb.JobKey, lease jobdb.ExecutionLease) string {
	return fmt.Sprintf("/v1/%s/%s/jobs/%s/leases/%s/configuration", endpoint.family, key.TenantId, key.JobId, lease.LeaseID())
}

func configToken(lease jobdb.ExecutionLease) string {
	return lease.(interface{ LeaseToken() string }).LeaseToken()
}

func (endpoint configEndpoint) checkHTTP(t *testing.T, key jobdb.JobKey, lease jobdb.ExecutionLease, token string, want int, snapshot *jobdb.ConfigurationSnapshot) {
	t.Helper()
	if endpoint.server == nil {
		return
	}
	status, headers, raw, err := endpoint.raw(t.Context(), http.MethodGet, endpoint.leaseURL(key, lease), "", "", token)
	require.NoError(t, err)
	require.Equal(t, want, status, "%s", raw)
	require.Equal(t, "no-store", headers.Get("Cache-Control"))
	if snapshot == nil {
		assertConfigDenied(t, headers, raw)
		return
	}
	var got jobdb.ConfigurationSnapshot
	require.NoError(t, json.Unmarshal(raw, &got))
	require.Equal(t, *snapshot, got)
	require.Equal(t, fmt.Sprintf("%q", snapshot.Revision), headers.Get("ETag"))
}

func assertConfigDenied(t *testing.T, headers http.Header, raw []byte) {
	t.Helper()
	require.Empty(t, headers.Get("ETag"))
	var object map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &object), "%s", raw)
	require.NotContains(t, object, "values")
	require.NotContains(t, object, "revision")
	require.NotContains(t, string(raw), "local-test-value")
	require.NotContains(t, string(raw), "tenant-test-value")
}

func newConfigCell(t *testing.T, runtime jobdb.ConsumerRuntime, ctx context.Context, tenant, name string) jobdb.Cell {
	t.Helper()
	cell, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: tenant, Name: name, Repo: "example.test/" + name})
	require.NoError(t, err)
	return cell
}

func configCellKey(cell jobdb.Cell) jobdb.CellKey {
	return jobdb.CellKey{TenantID: cell.TenantID, CellID: cell.ID}
}

func configJob(t *testing.T, runtime jobdb.ConsumerRuntime, ctx context.Context, cell jobdb.Cell, id string) jobdb.JobKey {
	t.Helper()
	job, err := runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: cell.TenantID, Cell: cell.Name, JobID: id, JobType: "recipe", Data: jobdb.NewTaskDataOrPanic("input"),
	}})
	require.NoError(t, err)
	return job.JobKey
}

func configLease(t *testing.T, runtime jobdb.ConsumerRuntime, ctx context.Context, key jobdb.JobKey, task string, duration time.Duration) jobdb.ExecutionLease {
	t.Helper()
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "recipe", TaskType: task}}, LeaseDuration: duration})
	require.NoError(t, err)
	require.NotNil(t, lease)
	return lease
}

func configSet(t *testing.T, ctx context.Context, admin jobdb.CellConfigurationAdmin, key jobdb.CellKey, name, value string) string {
	t.Helper()
	local, err := admin.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	current, err := admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: name, Value: json.RawMessage(value), ExpectedRevision: local.Revision})
	require.NoError(t, err)
	return current
}

func configRemove(t *testing.T, ctx context.Context, admin jobdb.CellConfigurationAdmin, key jobdb.CellKey, name, revision string) string {
	t.Helper()
	current, err := admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: key, Name: name, ExpectedRevision: revision})
	require.NoError(t, err)
	return current
}

func configSetTenant(t *testing.T, ctx context.Context, admin jobdb.ConfigurationAdmin, tenant, name, value string) {
	t.Helper()
	_, err := admin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: name, Value: json.RawMessage(value)})
	require.NoError(t, err)
}

func configOpenDB(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return db
}

func TestPostgresCellConfigurationConformance(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	for _, transport := range configTransports {
		t.Run(transport.name, func(t *testing.T) {
			base := celltest.Context(t.Context())
			ctx := configAuthorization(base, "verified")
			dsn := newDSN(t)
			db := configOpenDB(t, dsn)
			gate := &projectgate.Gate{}
			limits := jobdb.ConfigurationLimits{MaxRequestBytes: 256, MaxValueBytes: 90, MaxEntries: 10, MaxSnapshotBytes: 480}
			backend, err := pgruntime.NewSQLDB(projectgate.WithGate(ctx, gate), db, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir(), ConfigurationLimits: limits})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, backend.Close(context.Background())) })
			endpoint := transport.open(t, backend)
			owner := newConfigCell(t, endpoint, ctx, configurationTenant, "owner")
			sibling := newConfigCell(t, endpoint, ctx, configurationTenant, "task-route")
			foreign := newConfigCell(t, endpoint, ctx, otherConfigTenant, "owner")
			ownerKey, siblingKey, foreignKey := configCellKey(owner), configCellKey(sibling), configCellKey(foreign)

			t.Run("owning_cell", func(t *testing.T) {
				key := configJob(t, endpoint, ctx, owner, "retained-owner")
				configSet(t, ctx, endpoint.admin, ownerKey, "selected", privateConfigValue)
				configSet(t, ctx, endpoint.admin, siblingKey, "selected", `"wrong-sibling"`)
				name := "renamed-owner"
				owner, err = endpoint.UpdateCell(ctx, jobdb.UpdateCellRequest{CellKey: ownerKey, IfMatch: fmt.Sprintf("%q", owner.Revision), Name: &name})
				require.NoError(t, err)
				var lease jobdb.ExecutionLease
				for _, kind := range []string{"job", "task"} {
					if !t.Run(kind, func(t *testing.T) {
						task := ""
						if kind == "task" {
							initial, err := endpoint.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 0})
							require.NoError(t, err)
							task = "task-route"
							require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "recipe", TaskType: task}, TaskWait: &jobdb.TaskWait{InputOrdinal: 0, OutputOrdinal: 1, InputHash: initial.InputHash, ResumeJobType: "recipe"}}))
						}
						lease = configLease(t, endpoint, ctx, key, task, time.Minute)
						snapshot, err := lease.GetConfiguration(ctx)
						require.NoError(t, err)
						require.Equal(t, privateConfigValue, string(snapshot.Values["selected"]))
						if endpoint.server != nil {
							endpoint.checkHTTP(t, key, lease, configToken(lease), 200, &snapshot)
						}
					}) {
						return
					}
				}
			})

			t.Run("presence_and_removal", func(t *testing.T) {
				cell := newConfigCell(t, endpoint, ctx, configurationTenant, "presence")
				key := configCellKey(cell)
				configSetTenant(t, ctx, endpoint.tenant, configurationTenant, "tenant-only", `"tenant-test-value"`)
				values := []string{`false`, `0`, `""`, `[]`, `{}`, `null`}
				for i, value := range values {
					name := fmt.Sprintf("override-%d", i)
					configSetTenant(t, ctx, endpoint.tenant, configurationTenant, name, `"default"`)
					configSet(t, ctx, endpoint.admin, key, name, value)
				}
				revision := configSet(t, ctx, endpoint.admin, key, "local-only", `null`)
				job := configJob(t, endpoint, ctx, cell, "presence")
				lease := configLease(t, endpoint, ctx, job, "", time.Minute)
				snapshot, err := lease.GetConfiguration(ctx)
				require.NoError(t, err)
				local, err := endpoint.admin.GetCellConfiguration(ctx, key)
				require.NoError(t, err)
				tenant, err := endpoint.tenant.GetTenantConfiguration(ctx, configurationTenant)
				require.NoError(t, err)
				require.NotEqual(t, local.Revision, snapshot.Revision)
				require.NotEqual(t, tenant.Revision, snapshot.Revision)
				require.NotContains(t, local.Values, "tenant-only")
				require.NotContains(t, tenant.Values, "local-only")
				for i, value := range values {
					name := fmt.Sprintf("override-%d", i)
					require.Equal(t, value, string(snapshot.Values[name]))
					require.Equal(t, `"default"`, string(tenant.Values[name]))
				}
				require.Equal(t, `null`, string(snapshot.Values["local-only"]))
				configSetTenant(t, ctx, endpoint.tenant, configurationTenant, "override-0", `"current"`)
				snapshot, err = lease.GetConfiguration(ctx)
				require.NoError(t, err)
				require.Equal(t, `false`, string(snapshot.Values["override-0"]))
				revision = configRemove(t, ctx, endpoint.admin, key, "override-0", revision)
				revision = configRemove(t, ctx, endpoint.admin, key, "local-only", revision)
				snapshot, err = lease.GetConfiguration(ctx)
				require.NoError(t, err)
				require.Equal(t, `"current"`, string(snapshot.Values["override-0"]))
				require.NotContains(t, snapshot.Values, "local-only")
				for i := 1; i < len(values); i++ {
					revision = configRemove(t, ctx, endpoint.admin, key, fmt.Sprintf("override-%d", i), revision)
				}
				tenant, err = endpoint.tenant.GetTenantConfiguration(ctx, configurationTenant)
				require.NoError(t, err)
				snapshot, err = lease.GetConfiguration(ctx)
				require.NoError(t, err)
				require.Equal(t, tenant, snapshot)
				if endpoint.server != nil {
					endpoint.checkHTTP(t, job, lease, configToken(lease), 200, &snapshot)
				}
			})

			t.Run("sibling_isolation", func(t *testing.T) {
				configSet(t, ctx, endpoint.admin, ownerKey, "only-owner", `true`)
				siblingLease := configLease(t, endpoint, ctx, configJob(t, endpoint, ctx, sibling, "sibling"), "", time.Minute)
				snapshot, err := siblingLease.GetConfiguration(ctx)
				require.NoError(t, err)
				require.Equal(t, `"wrong-sibling"`, string(snapshot.Values["selected"]))
				require.NotContains(t, snapshot.Values, "only-owner")
			})

			t.Run("tenant_isolation", func(t *testing.T) {
				configSetTenant(t, ctx, endpoint.tenant, otherConfigTenant, "tenant-only", `"foreign-tenant"`)
				configSet(t, ctx, endpoint.admin, foreignKey, "selected", `"foreign-cell"`)
				lease := configLease(t, endpoint, ctx, configJob(t, endpoint, ctx, foreign, "foreign"), "", time.Minute)
				snapshot, err := lease.GetConfiguration(ctx)
				require.NoError(t, err)
				require.Equal(t, `"foreign-tenant"`, string(snapshot.Values["tenant-only"]))
				require.Equal(t, `"foreign-cell"`, string(snapshot.Values["selected"]))
				require.NotContains(t, snapshot.Values, "only-owner")
				_, err = endpoint.admin.GetCellConfiguration(ctx, jobdb.CellKey{TenantID: otherConfigTenant, CellID: owner.ID})
				require.ErrorIs(t, err, jobdb.ErrCellNotFound)
			})

			t.Run("local_conditions", func(t *testing.T) { testLocalConfigConditions(t, endpoint, ctx, configurationTenant) })
			t.Run("validation_and_limits", func(t *testing.T) { testLocalConfigLimits(t, endpoint, ctx, configurationTenant, limits) })
			t.Run("denied_admin", func(t *testing.T) { testLocalConfigDenial(t, endpoint, base, ctx, gate, db, owner) })
		})
	}
}

func testLocalConfigConditions(t *testing.T, endpoint configEndpoint, ctx context.Context, tenant string) {
	cell := newConfigCell(t, endpoint, ctx, tenant, "conditions")
	key := configCellKey(cell)
	job := configJob(t, endpoint, ctx, cell, "conditions")
	lease := configLease(t, endpoint, ctx, job, "", time.Minute)
	initial, err := endpoint.admin.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	set := jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "condition", Value: json.RawMessage(`true`)}
	remove := jobdb.RemoveCellConfigurationValueRequest{CellKey: key, Name: set.Name}
	check := func(revision string, want error, code int) {
		t.Helper()
		set.ExpectedRevision, remove.ExpectedRevision = revision, revision
		_, err = endpoint.admin.SetCellConfigurationValue(ctx, set)
		require.ErrorIs(t, err, want)
		_, err = endpoint.admin.RemoveCellConfigurationValue(ctx, remove)
		require.ErrorIs(t, err, want)
		if endpoint.server == nil {
			return
		}
		var tags []string
		if revision != "" {
			tags = append(tags, fmt.Sprintf("%q", revision))
		}
		for _, write := range []struct{ path, body string }{{"set", `{"name":"condition","value":true}`}, {"remove", `{"name":"condition"}`}} {
			status, headers, raw, err := endpoint.raw(t.Context(), http.MethodPost, endpoint.cellURL(key)+"/"+write.path, write.body, "verified", "", tags...)
			require.NoError(t, err)
			require.Equal(t, code, status, "%s", raw)
			require.Equal(t, "no-store", headers.Get("Cache-Control"))
			assertConfigDenied(t, headers, raw)
		}
	}
	check("", jobdb.ErrConfigurationConditionRequired, 428)
	noOverrides, err := lease.GetConfiguration(ctx)
	require.NoError(t, err)
	check(noOverrides.Revision, jobdb.ErrConfigurationRevisionMismatch, 412)
	current := configSet(t, ctx, endpoint.admin, key, set.Name, `true`)
	check(initial.Revision, jobdb.ErrConfigurationRevisionMismatch, 412)
	effective, err := lease.GetConfiguration(ctx)
	require.NoError(t, err)
	check(effective.Revision, jobdb.ErrConfigurationRevisionMismatch, 412)
	if endpoint.server != nil {
		strong := fmt.Sprintf("%q", current)
		for _, tags := range [][]string{{"W/" + strong}, {"*"}, {"invalid"}, {strong, strong}, {strong + ", " + strong}} {
			for _, write := range []struct{ path, body string }{{"set", `{"name":"condition","value":false}`}, {"remove", `{"name":"condition"}`}} {
				status, headers, raw, err := endpoint.raw(t.Context(), http.MethodPost, endpoint.cellURL(key)+"/"+write.path, write.body, "verified", "", tags...)
				require.NoError(t, err)
				require.Equal(t, 400, status, "%s", raw)
				assertConfigDenied(t, headers, raw)
			}
		}
		status, headers, raw, err := endpoint.raw(t.Context(), http.MethodGet, endpoint.cellURL(key), "", "verified", "")
		require.NoError(t, err)
		require.Equal(t, 200, status, "%s", raw)
		require.Equal(t, strong, headers.Get("ETag"))
		status, headers, raw, err = endpoint.raw(t.Context(), http.MethodPost, endpoint.cellURL(key)+"/set", `{"name":"condition","value":true}`, "verified", "", strong)
		require.NoError(t, err)
		require.Equal(t, 204, status, "%s", raw)
		require.Equal(t, strong, headers.Get("ETag"))
	}
	local, err := endpoint.admin.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	require.Equal(t, current, local.Revision)
	require.Equal(t, map[string]json.RawMessage{"condition": json.RawMessage(`true`)}, local.Values)
	require.NotEqual(t, current, configRemove(t, ctx, endpoint.admin, key, set.Name, current))
}

func testLocalConfigLimits(t *testing.T, endpoint configEndpoint, ctx context.Context, tenant string, limits jobdb.ConfigurationLimits) {
	key := configCellKey(newConfigCell(t, endpoint, ctx, tenant, "limits"))
	current := configSet(t, ctx, endpoint.admin, key, "object", `{"a":1,"b":2}`)
	set := jobdb.SetCellConfigurationValueRequest{CellKey: key, ExpectedRevision: current, Name: "object", Value: json.RawMessage(`{"b":2,"a":1.0}`)}
	same, err := endpoint.admin.SetCellConfigurationValue(ctx, set)
	require.NoError(t, err)
	require.Equal(t, current, same)
	require.Equal(t, current, configRemove(t, ctx, endpoint.admin, key, "not-present", current))
	for _, invalid := range []struct {
		name, value string
		want        error
	}{
		{"", `true`, jobdb.ErrInvalidConfigurationRequest},
		{"object", `{"repeated":1,"repeated":2}`, jobdb.ErrInvalidConfigurationRequest},
		{"object", fmt.Sprintf("%q", strings.Repeat("a", limits.MaxValueBytes+1)), jobdb.ErrConfigurationTooLarge},
	} {
		set.Name, set.Value = invalid.name, json.RawMessage(invalid.value)
		_, err := endpoint.admin.SetCellConfigurationValue(ctx, set)
		require.ErrorIs(t, err, invalid.want)
	}
	if endpoint.server != nil {
		body := strings.Repeat(" ", limits.MaxRequestBytes) + `{"name":"object","value":true}`
		status, headers, raw, err := endpoint.raw(t.Context(), http.MethodPost, endpoint.cellURL(key)+"/set", body, "verified", "", fmt.Sprintf("%q", current))
		require.NoError(t, err)
		require.Equal(t, 413, status, "%s", raw)
		assertConfigDenied(t, headers, raw)
	} else {
		_, err := endpoint.admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: key, Name: strings.Repeat("x", limits.MaxRequestBytes+1), ExpectedRevision: current})
		require.ErrorIs(t, err, jobdb.ErrConfigurationTooLarge)
	}
	for i := 1; i < limits.MaxEntries; i++ {
		current = configSet(t, ctx, endpoint.admin, key, fmt.Sprintf("entry-%d", i), `null`)
	}
	_, err = endpoint.admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "one-too-many", Value: json.RawMessage(`0`), ExpectedRevision: current})
	require.ErrorIs(t, err, jobdb.ErrConfigurationTooLarge)
	local, err := endpoint.admin.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	require.Equal(t, current, local.Revision)
	require.Len(t, local.Values, limits.MaxEntries)

	byteKey := configCellKey(newConfigCell(t, endpoint, ctx, tenant, "snapshot-bytes"))
	value := fmt.Sprintf("%q", strings.Repeat("a", limits.MaxValueBytes-2))
	for i := range 4 {
		current = configSet(t, ctx, endpoint.admin, byteKey, fmt.Sprintf("big-%d", i), value)
	}
	before, err := endpoint.admin.GetCellConfiguration(ctx, byteKey)
	require.NoError(t, err)
	_, err = endpoint.admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: byteKey, Name: "big-4", Value: json.RawMessage(value), ExpectedRevision: current})
	require.ErrorIs(t, err, jobdb.ErrConfigurationTooLarge)
	after, err := endpoint.admin.GetCellConfiguration(ctx, byteKey)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func testLocalConfigDenial(t *testing.T, endpoint configEndpoint, base, ctx context.Context, gate *projectgate.Gate, db *sql.DB, cell jobdb.Cell) {
	key := configCellKey(cell)
	local, err := endpoint.admin.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	set := jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "selected", ExpectedRevision: local.Revision, Value: json.RawMessage(`false`)}
	remove := jobdb.RemoveCellConfigurationValueRequest{CellKey: key, Name: set.Name, ExpectedRevision: local.Revision}
	for _, principal := range []string{"", "other", "project", "cell", "read", "set"} {
		deniedCtx := base
		if principal != "" {
			deniedCtx = configAuthorization(base, principal)
		}
		if principal != "read" {
			result, err := endpoint.admin.GetCellConfiguration(deniedCtx, key)
			require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden, principal)
			require.Empty(t, result)
		}
		if principal != "set" {
			revision, err := endpoint.admin.SetCellConfigurationValue(deniedCtx, set)
			require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden, principal)
			require.Empty(t, revision)
		}
		revision, err := endpoint.admin.RemoveCellConfigurationValue(deniedCtx, remove)
		require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden, principal)
		require.Empty(t, revision)
	}
	lease := configLease(t, endpoint, ctx, configJob(t, endpoint, ctx, cell, "admin-denial"), "", time.Minute)
	if endpoint.server != nil {
		for _, request := range []struct{ method, path, body string }{
			{http.MethodGet, "", ""}, {http.MethodPost, "/set", `{"name":"selected","value":false}`}, {http.MethodPost, "/remove", `{"name":"selected"}`},
		} {
			status, headers, raw, err := endpoint.raw(t.Context(), request.method, endpoint.cellURL(key)+request.path, request.body, "verified", configToken(lease), fmt.Sprintf("%q", local.Revision))
			require.NoError(t, err)
			require.Equal(t, 403, status, "%s", raw)
			assertConfigDenied(t, headers, raw)
		}
	} else {
		leaseCtx := cellstate.WithLease(ctx, cellstate.LeaseProof{LeaseID: lease.LeaseID()})
		_, err = endpoint.admin.GetCellConfiguration(leaseCtx, key)
		require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
		_, err = endpoint.admin.SetCellConfigurationValue(leaseCtx, set)
		require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
		_, err = endpoint.admin.RemoveCellConfigurationValue(leaseCtx, remove)
		require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
	}
	gate.Set(func(context.Context, string) error { return jobdb.ErrProjectUnavailable })
	defer gate.Set(nil)
	expected := jobdb.ErrProjectUnavailable
	if endpoint.server != nil {
		expected = jobdb.ErrConfigurationUnavailable
	}
	_, err = endpoint.admin.SetCellConfigurationValue(ctx, set)
	require.ErrorIs(t, err, expected)
	_, err = endpoint.admin.RemoveCellConfigurationValue(ctx, remove)
	require.ErrorIs(t, err, expected)
	_, err = db.ExecContext(ctx, `INSERT INTO pgjobdb.cell_configuration VALUES('unknown-tenant','unknown-cell','unadmitted')`)
	require.ErrorContains(t, err, "project")
	_, err = db.ExecContext(ctx, `TRUNCATE pgjobdb.cell_configuration`)
	require.ErrorContains(t, err, "scoped resource truncation is forbidden")
	after, err := endpoint.admin.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	require.Equal(t, local, after)
}
