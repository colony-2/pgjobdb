package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	"github.com/colony-2/jobdb/pkg/jobdb"
	remoteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	pgjobdbruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/integration/internal/jobdbtest"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime/internal/testsupport"
	"github.com/lib/pq"
)

func TestPostgresRuntimeConformance(t *testing.T) {
	// JobDB's suite shares operation deadlines across some groups of cases.
	// Start the server before those deadlines; database isolation belongs to
	// each fixture, without paying initdb/start/stop costs for every case.
	newRuntime := conformanceRuntimeFactory(t)
	routes := runtimetest.Capabilities{
		Leases: true, SchemaRegistry: true, RuntimeStorage: true,
	}
	harnesses := []runtimetest.Harness{
		{
			Name: "postgres", Capabilities: routes,
			New: func(tb testing.TB) runtimetest.Fixture {
				runtime := newRuntime(tb)
				view := jobdbtest.NewProjectBackend(runtime, "")
				return runtimetest.Fixture{Runtime: view, SchemaRegistry: view.(jobdb.JobSchemaRegistry), Cleanup: runtime.Close}
			},
		},
	}
	for _, signed := range []bool{false, true} {
		name := "remote-postgres"
		if signed {
			name = "signed-remote-postgres"
		}
		harnesses = append(harnesses, runtimetest.Harness{Name: name, Capabilities: routes, New: func(tb testing.TB) runtimetest.Fixture {
			runtime := newRuntime(tb)
			var handler http.Handler = remoteruntime.NewConsumerServer(runtime)
			if signed {
				var err error
				handler, err = remoteruntime.NewConsumerServerWithOptions(runtime, remoteruntime.ServerOptions{LeaseTokenSigningKey: []byte("postgres-conformance-signing-key-32-bytes"), LeaseTokenAudience: "pg-conformance"})
				if err != nil {
					tb.Fatal(err)
				}
			}
			server := httptest.NewServer(selectionTestHandler(handler))
			tb.Cleanup(server.Close)
			remote, err := remoteruntime.New(server.URL, server.Client())
			if err != nil {
				tb.Fatal(err)
			}
			view := jobdbtest.NewProjectClient(remote, runtime, "")
			backend := jobdbtest.NewProjectBackend(runtime, "").(jobdbtest.LeaseTransport)
			return runtimetest.Fixture{Runtime: view, SchemaRegistry: view.(jobdb.JobSchemaRegistry), LeaseEventLeaseValidity: backend.ValidateExecutionLeaseByID, Cleanup: func(ctx context.Context) error { server.Close(); return runtime.Close(ctx) }}
		}})
	}

	runtimetest.RunWorkflowRuntimeConformance(t, harnesses...)
	t.Run("compact_lists", func(t *testing.T) { runtimetest.RunCompactListConformance(t, harnesses...) })
}

func conformanceRuntimeFactory(t *testing.T) func(testing.TB) *pgjobdbruntime.Runtime {
	t.Helper()
	newDSN := conformanceDSNFactory(t)
	return func(tb testing.TB) *pgjobdbruntime.Runtime {
		tb.Helper()
		dsn := newDSN(tb)
		ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
		defer cancel()
		runtime, err := pgjobdbruntime.OpenDSN(ctx, dsn, pgjobdbruntime.Config{BlobStoreURI: "blobfs://" + tb.TempDir()})
		if err != nil {
			tb.Fatalf("create conformance runtime: %v", err)
		}
		tb.Cleanup(func() { _ = runtime.Close(celltest.Context(context.Background())) })
		return runtime
	}
}

func conformanceDSNFactory(t *testing.T) func(testing.TB) string {
	return databaseDSNFactory(t, "", projectfixture.Prepare)
}

func databaseDSNFactory(t *testing.T, externalDSN string, prepare func(context.Context, *sql.DB) error) func(testing.TB) string {
	t.Helper()
	dsn := externalDSN
	if dsn == "" {
		var stop func()
		var err error
		dsn, stop, err = testsupport.StartEmbeddedPostgres()
		if err != nil {
			t.Fatalf("start conformance Postgres: %v", err)
		}
		t.Cleanup(stop)
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	var next atomic.Uint64
	return func(tb testing.TB) string {
		tb.Helper()
		ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
		defer cancel()
		database := fmt.Sprintf("conformance_%d_%d", time.Now().UnixNano(), next.Add(1))
		if _, err := admin.ExecContext(ctx, "CREATE DATABASE "+pq.QuoteIdentifier(database)); err != nil {
			tb.Fatalf("create conformance database: %v", err)
		}
		tb.Cleanup(func() {
			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
			defer cancel()
			if _, err := admin.ExecContext(ctx, "DROP DATABASE "+pq.QuoteIdentifier(database)+" WITH (FORCE)"); err != nil {
				tb.Errorf("drop conformance database: %v", err)
			}
		})
		uri, err := url.Parse(dsn)
		if err != nil {
			tb.Fatal(err)
		}
		uri.Path = "/" + database
		fixtureDB, err := sql.Open("postgres", uri.String())
		if err != nil {
			tb.Fatal(err)
		}
		if prepare != nil {
			err = prepare(ctx, fixtureDB)
		}
		if err != nil {
			fixtureDB.Close()
			tb.Fatal(err)
		}
		fixtureDB.Close()
		return uri.String()
	}
}

func TestConformanceFixturesAreIsolated(t *testing.T) {
	newRuntime := conformanceRuntimeFactory(t)
	first, second := newRuntime(t), newRuntime(t)
	ctx := celltest.Context(context.Background())
	req := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "c2", JobID: "same-id", JobType: "job", Data: jobdb.NewTaskDataOrPanic(1)}}
	handle, err := celltest.Submit(first, ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.GetJob(ctx, handle.JobKey); !errors.Is(err, jobdb.ErrJobNotFound) {
		t.Fatalf("scheduler leaked across fixtures: %v", err)
	}
	if _, err := second.GetChapter(ctx, jobdb.ChapterRef{JobKey: handle.JobKey, Ordinal: 0}); !errors.Is(err, jobdb.ErrJobNotFound) {
		t.Fatalf("chapter leaked across fixtures: %v", err)
	}
	req.Job.Data = jobdb.NewTaskDataOrPanic(2)
	if _, err := celltest.Submit(second, ctx, req); err != nil {
		t.Fatalf("independent submission: %v", err)
	}
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := second.GetJob(ctx, handle.JobKey); err != nil {
		t.Fatalf("closing a fixture stopped the other runtime: %v", err)
	}
}

func TestPostgresCellConformance(t *testing.T) {
	factory := conformanceRuntimeFactory(t)
	t.Run("direct", func(t *testing.T) { runtimetest.RunCellConformance(t, jobdbtest.NewProjectBackend(factory(t), "")) })
	t.Run("remote", func(t *testing.T) {
		rt := factory(t)
		server := httptest.NewServer(celltest.Handler(remoteruntime.NewConsumerServer(rt)))
		defer server.Close()
		remote, err := remoteruntime.New(server.URL, server.Client())
		if err != nil {
			t.Fatal(err)
		}
		runtimetest.RunCellConformance(t, jobdbtest.NewProjectClient(remote, rt, ""))
	})
}
