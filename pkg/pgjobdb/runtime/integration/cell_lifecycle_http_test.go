package integration_test

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	pg "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

type lifecycleHTTPResult struct {
	status            int
	etag, contentType string
	body              string
	err               error
}

func lifecycleHTTP(server *httptest.Server, method, path, role, body string, tags ...string) lifecycleHTTPResult {
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, server.URL+path, reader)
	if err != nil {
		return lifecycleHTTPResult{err: err}
	}
	if reader != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+role)
	for _, tag := range tags {
		req.Header.Add("If-Match", tag)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		return lifecycleHTTPResult{err: err}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return lifecycleHTTPResult{resp.StatusCode, resp.Header.Get("ETag"), resp.Header.Get("Content-Type"), string(raw), err}
}

func requireLifecycleCell(t *testing.T, response lifecycleHTTPResult) jobdb.Cell {
	t.Helper()
	require.NoError(t, response.err)
	require.Equal(t, http.StatusOK, response.status, response.body)
	var payload struct {
		jobdb.Cell
		ProjectID string `json:"projectId"`
	}
	require.NoError(t, json.Unmarshal([]byte(response.body), &payload))
	cell := payload.Cell
	if cell.TenantID == "" {
		cell.TenantID = payload.ProjectID
	}
	require.NotEmpty(t, cell.TenantID)
	require.NotEmpty(t, cell.Revision)
	require.Equal(t, cellTag(cell), response.etag)
	return cell
}

func requireLifecycleError(t *testing.T, response lifecycleHTTPResult, status int, code string) {
	t.Helper()
	require.NoError(t, response.err)
	require.Equal(t, status, response.status, response.body)
	require.Contains(t, response.contentType, "application/json")
	var payload struct{ Code string }
	require.NoError(t, json.Unmarshal([]byte(response.body), &payload))
	require.Equal(t, code, payload.Code, response.body)
}

type lifecycleHTTPTransport struct{ http.RoundTripper }

func (transport lifecycleHTTPTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer writer")
	return transport.RoundTripper.RoundTrip(req)
}

func lifecycleClient(t *testing.T, server *httptest.Server, family string) *remote.Runtime {
	t.Helper()
	transport := &http.Client{Transport: lifecycleHTTPTransport{server.Client().Transport}}
	client, err := remote.New(server.URL, transport)
	if family == "projects" {
		client, err = remote.NewProjectRuntime(server.URL, transport)
	}
	require.NoError(t, err)
	return client
}

func lifecycleIngress(tenant string, handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		grants := maps.Clone(lifecycleGrants)
		scope := tenant
		var cells map[string]bool
		switch req.Header.Get("Authorization") {
		case "Bearer writer":
		case "Bearer missing_read_grant":
			delete(grants, "cells.get")
		case "Bearer no_retire":
			delete(grants, "cells.retire")
		case "Bearer no_restore":
			delete(grants, "cells.restore")
		case "Bearer hidden_cell":
			cells = map[string]bool{"not-this-cell": true}
		case "Bearer wrong_tenant":
			scope = "wrong-tenant"
		default:
			http.Error(w, "missing test ingress", http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, req.WithContext(cellScope(req.Context(), scope, grants, cells)))
	})
}

func TestPostgresCellLifecycleHTTP(t *testing.T) {
	newDSN := conformanceDSNFactory(t)
	for _, family := range []string{"tenants", "projects"} {
		t.Run(family, func(t *testing.T) {
			db := openLifecycleDB(t, newDSN(t))
			rt, err := pg.NewSQLDB(context.Background(), db, pg.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, rt.Close(context.Background())) })
			ctx, tenant := lifecycleSetup(t, rt)
			server := httptest.NewServer(lifecycleIngress(tenant, remote.NewConsumerServer(rt)))
			defer server.Close()
			client := lifecycleClient(t, server, family)
			base := "/v1/" + family + "/" + tenant + "/cells"
			write := func(served *httptest.Server, cell jobdb.Cell, action, role, body string, tags ...string) lifecycleHTTPResult {
				return lifecycleHTTP(served, http.MethodPost, base+"/"+cell.ID+"/"+action, role, body, tags...)
			}
			fresh := func(t *testing.T, name, action string) (original, current jobdb.Cell) {
				t.Helper()
				original = newLifecycleCell(t, ctx, rt, tenant, name)
				if action == "restore" {
					return original, retireCell(t, ctx, rt, original)
				}
				return original, original
			}
			checkRemoved := func(t *testing.T, served *httptest.Server, cell jobdb.Cell, action string) {
				t.Helper()
				before := cellRow(t, db, tenant, cell.ID)
				unmatched := write(served, cell, "not-a-route", "writer", "", cellTag(cell))
				require.NoError(t, unmatched.err)
				require.Equal(t, http.StatusNotFound, unmatched.status, unmatched.body)
				require.NotContains(t, unmatched.contentType, "application/json")
				result := write(served, cell, action, "writer", "", cellTag(cell))
				require.NoError(t, result.err)
				require.Equal(t, unmatched, result)
				require.Equal(t, before, cellRow(t, db, tenant, cell.ID))
			}
			t.Run("retire_and_restore", func(t *testing.T) {
				cell, _ := fresh(t, "roundtrip", "retire")
				old, err := submitCellWork(ctx, rt, cell, "http-retained-history")
				require.NoError(t, err)
				lease, err := acquireCellWork(ctx, rt, old.JobKey)
				require.NoError(t, err)
				require.NotNil(t, lease)
				completeCellWork(t, ctx, lease)
				history, err := rt.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: old.JobKey})
				require.NoError(t, err)
				require.NotEmpty(t, history)
				retired := requireLifecycleCell(t, write(server, cell, "retire", "writer", "", cellTag(cell)))
				require.Equal(t, jobdb.CellRetired, retired.State)
				require.NotNil(t, retired.RetiredAt)
				require.Greater(t, retired.UpdatedAt.UnixNano(), cell.UpdatedAt.UnixNano())
				require.NotEqual(t, cell.Revision, retired.Revision)
				restored := requireLifecycleCell(t, write(server, retired, "restore", "writer", "", cellTag(retired)))
				require.Greater(t, restored.UpdatedAt.UnixNano(), retired.UpdatedAt.UnixNano())
				require.NotEqual(t, retired.Revision, restored.Revision)
				expected := cell
				expected.Revision, expected.UpdatedAt = restored.Revision, restored.UpdatedAt
				require.Equal(t, expected, restored)
				retry, err := client.RestoreCell(ctx, jobdb.RestoreCellRequest{CellKey: lifecycleKey(restored), IfMatch: cellTag(restored)})
				require.NoError(t, err)
				require.Equal(t, restored, retry)
				chapters, err := rt.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: old.JobKey})
				require.NoError(t, err)
				require.Equal(t, history, chapters)
			})
			t.Run("authorization", func(t *testing.T) {
				for _, action := range []string{"retire", "restore"} {
					t.Run(action, func(t *testing.T) {
						for _, test := range []struct {
							name, role, code string
							status           int
						}{
							{"missing_read_grant", "missing_read_grant", "forbidden", 403},
							{"missing_action_grant", "no_" + action, "forbidden", 403},
							{"hidden_cell", "hidden_cell", "not_found", 404},
							{"wrong_tenant", "wrong_tenant", "forbidden", 403},
						} {
							t.Run(test.name, func(t *testing.T) {
								_, current := fresh(t, action+"-"+strings.ReplaceAll(test.name, "_", "-"), action)
								before := cellRow(t, db, tenant, current.ID)
								requireLifecycleError(t, write(server, current, action, test.role, "", cellTag(current)), test.status, test.code)
								require.Equal(t, before, cellRow(t, db, tenant, current.ID))
							})
						}
					})
				}
			})
			t.Run("strong_preconditions", func(t *testing.T) {
				for _, action := range []string{"retire", "restore"} {
					t.Run(action, func(t *testing.T) {
						for _, test := range []struct {
							name, code string
							status     int
							tags       []string
						}{
							{"missing_header", "precondition_required", 428, nil},
							{"bare_tag", "invalid_request", 400, []string{"bare"}},
							{"weak_tag", "invalid_request", 400, []string{`W/"weak"`}},
							{"wildcard_tag", "invalid_request", 400, []string{"*"}},
							{"malformed_tag", "invalid_request", 400, []string{`"unterminated`}},
							{"comma_list", "invalid_request", 400, []string{`"one", "two"`}},
							{"duplicate_headers", "invalid_request", 400, []string{`"one"`, `"two"`}},
							{"quoted_space_in_tag", "invalid_request", 400, []string{`"bad tag"`}},
						} {
							t.Run(test.name, func(t *testing.T) {
								_, current := fresh(t, action+"-"+strings.ReplaceAll(test.name, "_", "-"), action)
								before := cellRow(t, db, tenant, current.ID)
								requireLifecycleError(t, write(server, current, action, "writer", "", test.tags...), test.status, test.code)
								require.Equal(t, before, cellRow(t, db, tenant, current.ID))
							})
						}
						t.Run("well_formed_stale_tag", func(t *testing.T) {
							original, current := fresh(t, action+"-stale", action)
							if action == "retire" {
								name := "retire-stale-renamed"
								var err error
								current, err = rt.UpdateCell(ctx, jobdb.UpdateCellRequest{CellKey: lifecycleKey(original), IfMatch: cellTag(original), Name: &name})
								require.NoError(t, err)
							}
							before := cellRow(t, db, tenant, current.ID)
							requireLifecycleError(t, write(server, current, action, "writer", "", cellTag(original)), 412, "precondition_failed")
							require.Equal(t, before, cellRow(t, db, tenant, current.ID))
							changed := requireLifecycleCell(t, write(server, current, action, "writer", "", cellTag(current)))
							require.NotEqual(t, before.Revision, changed.Revision)
						})
					})
				}
				t.Run("restore_body", func(t *testing.T) {
					_, current := fresh(t, "restore-request-body", "restore")
					before := cellRow(t, db, tenant, current.ID)
					requireLifecycleError(t, write(server, current, "restore", "writer", "{}", cellTag(current)), 400, "invalid_request")
					require.Equal(t, before, cellRow(t, db, tenant, current.ID))
				})
				t.Run("active_restore_stale_tag", func(t *testing.T) {
					_, retired := fresh(t, "restore-active-stale", "restore")
					restored := requireLifecycleCell(t, write(server, retired, "restore", "writer", "", cellTag(retired)))
					before := cellRow(t, db, tenant, retired.ID)
					requireLifecycleError(t, write(server, restored, "restore", "writer", "", cellTag(retired)), 412, "precondition_failed")
					require.Equal(t, before, cellRow(t, db, tenant, retired.ID))
				})
				t.Run("competing_restores", func(t *testing.T) {
					_, retired := fresh(t, "restore-competing", "restore")
					start := make(chan struct{})
					results := make(chan lifecycleHTTPResult, 2)
					for range 2 {
						go func() { <-start; results <- write(server, retired, "restore", "writer", "", cellTag(retired)) }()
					}
					close(start)
					winner, loser := <-results, <-results
					if loser.status == http.StatusOK {
						winner, loser = loser, winner
					}
					restored := requireLifecycleCell(t, winner)
					requireLifecycleError(t, loser, 412, "precondition_failed")
					require.Equal(t, restored.Revision, cellRow(t, db, tenant, retired.ID).Revision)
				})
			})
			t.Run("work_eligibility", func(t *testing.T) {
				cell, _ := fresh(t, "http-work", "retire")
				submit := func(id string) (jobdb.JobHandle, error) {
					return client.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: tenant, JobID: id, Cell: cell.Name, JobType: "work", Data: jobdb.NewTaskDataOrPanic(1)}})
				}
				acquire := func(key jobdb.JobKey) (jobdb.ExecutionLease, error) {
					return client.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "http-worker", Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute})
				}
				old, err := submit("http-old")
				require.NoError(t, err)
				before := cellRow(t, db, tenant, cell.ID)
				requireLifecycleError(t, write(server, cell, "retire", "writer", "", cellTag(cell)), 409, "cell_busy")
				require.Equal(t, before, cellRow(t, db, tenant, cell.ID))
				lease, err := acquire(old.JobKey)
				require.NoError(t, err)
				require.NotNil(t, lease)
				completeCellWork(t, ctx, lease)
				retired := requireLifecycleCell(t, write(server, cell, "retire", "writer", "", cellTag(cell)))
				_, err = submit("http-blocked")
				require.ErrorIs(t, err, jobdb.ErrCellRetired)
				restored, err := client.RestoreCell(ctx, jobdb.RestoreCellRequest{CellKey: lifecycleKey(retired), IfMatch: cellTag(retired)})
				require.NoError(t, err)
				require.Equal(t, jobdb.CellActive, restored.State)
				freshJob, err := submit("http-fresh")
				require.NoError(t, err)
				lease, err = acquire(freshJob.JobKey)
				require.NoError(t, err)
				require.NotNil(t, lease)
				lease, err = acquire(old.JobKey)
				require.NoError(t, err)
				require.Nil(t, lease)
			})
			t.Run("historical_marker", func(t *testing.T) {
				cell, _ := fresh(t, "marked", "retire")
				markCell(t, db, cell)
				before := cellRow(t, db, tenant, cell.ID)
				read := lifecycleHTTP(server, http.MethodGet, base+"/"+cell.ID, "writer", "")
				require.Equal(t, cell, requireLifecycleCell(t, read))
				require.NotContains(t, read.body, `"archivedAt"`)
				for _, filter := range []string{"", "&archived=true", "&archived=false", "&archived=not-a-boolean"} {
					list := lifecycleHTTP(server, http.MethodGet, base+"?state=ACTIVE&name=marked"+filter, "writer", "")
					require.NoError(t, list.err)
					require.Equal(t, 200, list.status, list.body)
					require.NotContains(t, list.body, `"archivedAt"`)
					var page struct {
						Cells []struct {
							jobdb.Cell
							ProjectID string `json:"projectId"`
						}
					}
					require.NoError(t, json.Unmarshal([]byte(list.body), &page))
					require.Len(t, page.Cells, 1)
					listed := page.Cells[0].Cell
					if listed.TenantID == "" {
						listed.TenantID = page.Cells[0].ProjectID
					}
					require.Equal(t, cell, listed)
				}
				requireLifecycleError(t, write(server, cell, "retire", "writer", "", `"bad tag"`), 400, "invalid_request")
				require.Equal(t, before, cellRow(t, db, tenant, cell.ID))
				retired := requireLifecycleCell(t, write(server, cell, "retire", "writer", "", cellTag(cell)))
				require.Equal(t, before.Marker, cellRow(t, db, tenant, cell.ID).Marker)
				restored := requireLifecycleCell(t, write(server, cell, "restore", "writer", "", cellTag(retired)))
				require.Equal(t, jobdb.CellActive, restored.State)
				require.Equal(t, before.Marker, cellRow(t, db, tenant, cell.ID).Marker)
			})
			t.Run("pagination_and_scope", func(t *testing.T) {
				allowed := newLifecycleCell(t, ctx, rt, tenant, "page-allowed")
				other := newLifecycleCell(t, ctx, rt, tenant, "page-other")
				query := base + "?pageSize=1&state=ACTIVE"
				var seen []string
				for cursor := ""; ; {
					path := query
					if cursor != "" {
						path += "&pageToken=" + url.QueryEscape(cursor)
					}
					result := lifecycleHTTP(server, http.MethodGet, path, "writer", "")
					require.NoError(t, result.err)
					require.Equal(t, 200, result.status, result.body)
					var page jobdb.ListCellsResponse
					require.NoError(t, json.Unmarshal([]byte(result.body), &page))
					require.Len(t, page.Cells, 1)
					require.NotContains(t, seen, page.Cells[0].ID)
					seen = append(seen, page.Cells[0].ID)
					if page.NextPageToken == "" {
						break
					}
					cursor = page.NextPageToken
				}
				require.Contains(t, seen, allowed.ID)
				require.Contains(t, seen, other.ID)
				result := lifecycleHTTP(server, http.MethodGet, query, "hidden_cell", "")
				require.NoError(t, result.err)
				require.Equal(t, 200, result.status, result.body)
				var page jobdb.ListCellsResponse
				require.NoError(t, json.Unmarshal([]byte(result.body), &page))
				require.Empty(t, page.Cells)
				require.Empty(t, page.NextPageToken)
			})
			t.Run("archive_routes_absent", func(t *testing.T) {
				cell, _ := fresh(t, "removed-routes", "retire")
				markCell(t, db, cell)
				for _, action := range []string{"archive", "unarchive"} {
					t.Run(action, func(t *testing.T) { checkRemoved(t, server, cell, action) })
				}
			})
			t.Run("signed_token_constructor", func(t *testing.T) {
				handler, err := remote.NewConsumerServerWithOptions(rt, remote.ServerOptions{
					LeaseTokenSigningKey: []byte("postgres-lifecycle-fixture-signing-key"), LeaseTokenAudience: "pg-cell-lifecycle",
				})
				require.NoError(t, err)
				signed := httptest.NewServer(lifecycleIngress(tenant, handler))
				defer signed.Close()
				cell, _ := fresh(t, "signed-token", "retire")
				retired := requireLifecycleCell(t, write(signed, cell, "retire", "writer", "", cellTag(cell)))
				restored, err := lifecycleClient(t, signed, family).RestoreCell(ctx, jobdb.RestoreCellRequest{CellKey: lifecycleKey(retired), IfMatch: cellTag(retired)})
				require.NoError(t, err)
				require.Equal(t, jobdb.CellActive, restored.State)
				for _, action := range []string{"archive", "unarchive"} {
					t.Run(action, func(t *testing.T) { checkRemoved(t, signed, restored, action) })
				}
			})
		})
	}
}
