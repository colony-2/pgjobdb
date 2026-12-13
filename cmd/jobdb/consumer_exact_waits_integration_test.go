//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func TestPostgresConsumerExactWaitCommands(t *testing.T) {
	ctx := celltest.Context(context.Background())
	embedded, err := pgruntime.StartEmbeddedRuntime(ctx, projectfixture.Prepare)
	require.NoError(t, err)
	defer embedded.Shutdown()
	runtime := embedded.Runtime
	submit := func(id string, dependencies ...jobdb.Dependency) jobdb.JobHandle {
		t.Helper()
		handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
			TenantId: "c2", Cell: "test", CellRepo: "example.test/test", JobID: id, JobType: "work",
			Data: jobdb.NewTaskDataOrPanic(nil), Dependencies: dependencies,
		}})
		require.NoError(t, err)
		return handle
	}
	producer := submit("producer")
	edge := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: producer.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}
	consumer := submit("consumer", edge)
	submit("consumer-2", edge)
	t.Setenv("JOBDB_BEARER_TOKEN", "consumer-cli-token")
	for _, mode := range []string{"default", "signed"} {
		t.Run(mode, func(t *testing.T) {
			var handler http.Handler = remote.NewConsumerServer(runtime)
			if mode == "signed" {
				var err error
				handler, err = remote.NewConsumerServerWithOptions(runtime, remote.ServerOptions{LeaseTokenSigningKey: []byte("cli-consumer-key-at-least-32-bytes-long")})
				require.NoError(t, err)
			}
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				calls.Add(1)
				if request.Header.Get("Authorization") != "Bearer consumer-cli-token" {
					http.Error(writer, "denied", http.StatusForbidden)
					return
				}
				administrativeCellIngress(handler).ServeHTTP(writer, request)
			}))
			defer server.Close()
			run := func(args ...string) string {
				t.Helper()
				args = append([]string{"dependency-waits", "--project", "c2", "--url", server.URL}, args...)
				output, err := executeRoot(t, args...)
				require.NoError(t, err, "%v: %s", args, output)
				return output
			}
			var wait jobdb.DependencyWaitInfo
			require.NoError(t, json.Unmarshal([]byte(run("get", consumer.JobKey.JobId, "submission")), &wait))
			require.Equal(t, consumer.JobKey.JobId, wait.JobKey.JobId)
			require.Equal(t, producer.JobKey.JobId, wait.Dependencies[0].Target.JobID)
			var page jobdb.ListDependencyWaitsResponse
			require.NoError(t, json.Unmarshal([]byte(run("list", "--target-job", producer.JobKey.JobId, "--page-size", "1")), &page))
			require.Len(t, page.Waits, 1)
			require.NotEmpty(t, page.NextPageToken)
			first := page.Waits[0].JobKey
			var next jobdb.ListDependencyWaitsResponse
			require.NoError(t, json.Unmarshal([]byte(run("list", "--target-job", producer.JobKey.JobId, "--page-size", "1", "--page-token", page.NextPageToken)), &next))
			require.Len(t, next.Waits, 1)
			require.NotEqual(t, first, next.Waits[0].JobKey)
			before := calls.Load()
			_, err := executeRoot(t, "dependency-waits", "list", "--project", "c2", "--url", server.URL, "--target-goal", "retired")
			require.Error(t, err)
			require.Equal(t, before, calls.Load())
		})
	}
}
