//go:build published_goals

package publishedgoals_test

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/stretchr/testify/require"
	"io"
)

// Required PostgreSQL startup and SQL errors are failures, never skips.
func TestPublishedGoals(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := uint32(listener.Addr().(*net.TCPAddr).Port)
	require.NoError(t, listener.Close())
	directory := t.TempDir()
	postgres := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().Port(port).RuntimePath(filepath.Join(directory, "runtime")).DataPath(filepath.Join(directory, "data")))
	require.NoError(t, postgres.Start())
	defer func() { require.NoError(t, postgres.Stop()) }()
	ctx := jobdb.WithProjectAdministration(runtimetest.PrimaryGoalContext(context.Background()), func(context.Context) error { return nil })
	admin, err := sql.Open("postgres", fmt.Sprintf("host=localhost port=%d user=postgres password=postgres dbname=postgres sslmode=disable", port))
	require.NoError(t, err)
	defer admin.Close()
	var version string
	require.NoError(t, admin.QueryRowContext(ctx, `SELECT version()`).Scan(&version))
	t.Log(version)
	fresh := func(name string) *sql.DB {
		_, err := admin.ExecContext(ctx, "CREATE DATABASE "+name)
		require.NoError(t, err)
		db, err := sql.Open("postgres", fmt.Sprintf("host=localhost port=%d user=postgres password=postgres dbname=%s sslmode=disable", port, name))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		return db
	}
	transport := func(t *testing.T, rt *pgruntime.Runtime, name string) jobdb.ConsumerRuntime {
		view := NewProjectBackend(rt, "")
		if name == "direct" {
			return view
		}
		var handler http.Handler = remote.NewConsumerServer(rt)
		if name == "signed" {
			handler, err = remote.NewConsumerServerWithOptions(rt, remote.ServerOptions{LeaseTokenSigningKey: []byte("published-acceptance-key-at-least-32-bytes"), LeaseTokenAudience: "published-goals"})
			require.NoError(t, err)
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			handler.ServeHTTP(w, r.WithContext(runtimetest.PrimaryGoalContext(r.Context())))
		}))
		t.Cleanup(server.Close)
		client, err := remote.New(server.URL, server.Client())
		require.NoError(t, err)
		return NewProjectClient(client, rt, "")
	}
	for _, name := range []string{"direct", "default", "signed"} {
		t.Run(name, func(t *testing.T) {
			db := fresh("published_" + name)
			_, err := projects.Initialize(ctx, db, participants, io.Discard)
			require.NoError(t, err)
			rt, err := pgruntime.NewSQLDB(ctx, db, pgruntime.Config{BlobStoreURI: "blobfs://" + t.TempDir()})
			require.NoError(t, err)
			defer rt.Close(ctx)
			client := transport(t, rt, name)
			t.Run("admission", func(t *testing.T) { runtimetest.RunGoalAdmissionConformance(t, client) })
			t.Run("protected", func(t *testing.T) { runtimetest.RunTerminalFailureConformance(t, client) })
			require.NoError(t, (installer.Installer{DB: db}).Verify(ctx))
		})
	}
}
