package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func TestAdministrativeIngressOmitsPrimarySelectionAuthority(t *testing.T) {
	called := false
	handler := administrativeCellIngress(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		ctx := r.Context()
		require.False(t, jobdb.HasPrimaryGoalSelectionAuthorizer(ctx))
		authority, ok := jobdb.CellAuthorityFromContext(ctx)
		require.True(t, ok)
		require.False(t, authority.Permissions["goals.select-primary"])
		require.True(t, authority.Permissions["jobs.submit"])
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", nil))
	require.True(t, called)
	// Untrusted request headers cannot install the context hook or permissions.
	request := httptest.NewRequest(http.MethodPost, "/", nil)
	request.Header.Set("goals.select-primary", "true")
	require.False(t, jobdb.HasPrimaryGoalSelectionAuthorizer(request.Context()))
	require.ErrorIs(t, jobdb.AuthorizePrimaryGoalSelection(request.Context(), jobdb.GoalKey{TenantId: "c2", GoalID: "goal"}, jobdb.ResolvedCell{CellID: "cell"}), jobdb.ErrPrimaryGoalSelectionForbidden)
}

// Execute fresh trees so command flags and environment never leak between cases.
func executeRoot(t *testing.T, args ...string) (string, error) {
	t.Helper()
	root := newRootCmd()
	var output bytes.Buffer
	root.SetOut(&output)
	root.SetErr(&output)
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return output.String(), err
}

func TestConsumerGoalsCommandTree(t *testing.T) {
	t.Setenv("JOBDB_BEARER_TOKEN", "")
	for _, args := range [][]string{{"--help"}, {"jobs", "list", "--help"}, {"dependency-waits", "--help"}, {"completion", "bash"}, {"completion", "zsh"}, {"completion", "fish"}, {"completion", "powershell"}, {"__complete", "goa"}} {
		output, err := executeRoot(t, args...)
		require.NoError(t, err, "%v: %s", args, output)
		require.NotContains(t, output, "add-candidate")
		require.NotContains(t, output, "--goal")
		require.NotContains(t, output, "--target-goal")
	}
	output, err := executeRoot(t, "--help")
	require.NoError(t, err)
	require.Contains(t, output, "dependency-waits")
	require.NotContains(t, output, "\n  goals ")
}

func TestDirectMigrationCommandsRemoved(t *testing.T) {
	t.Setenv("JOBDB_POSTGRES_DSN", "")
	for _, args := range [][]string{{"direct", "--help"}, {"completion", "bash"}, {"__complete", "direct", ""}} {
		output, err := executeRoot(t, args...)
		require.NoError(t, err, "%v", args)
		require.NotContains(t, output, "check-migrate")
		require.NotContains(t, output, "direct migrate")
	}
	for _, command := range []string{"check-migrate", "migrate"} {
		_, err := executeRoot(t, "direct", command)
		require.ErrorContains(t, err, "unknown command")
	}
}

func TestConsumerGoalsRejectBeforeHTTP(t *testing.T) {
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); w.WriteHeader(500) }))
	defer server.Close()
	for _, args := range [][]string{
		{"goals", "add-candidate", "goal", "job"},
		{"goals", "get", "goal"},
		{"goals", "fail", "goal"},
		{"goals", "list"},
	} {
		output, err := executeRoot(t, args...)
		require.ErrorContains(t, err, "unknown command")
		require.NotContains(t, output, "connection refused")
		require.Zero(t, requests.Load())
	}
	for _, args := range [][]string{
		{"jobs", "list", "--tenant", "c2", "--url", server.URL, "--goal", "g"},
		{"dependency-waits", "list", "--tenant", "c2", "--url", server.URL, "--target-goal", "g"},
	} {
		_, err := executeRoot(t, args...)
		require.ErrorContains(t, err, "unknown flag", "%v", args)
		require.Zero(t, requests.Load(), "%v", args)
	}
}
