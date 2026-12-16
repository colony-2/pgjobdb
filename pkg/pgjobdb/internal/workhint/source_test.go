package workhint

import (
	"context"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func TestSourceScopesAndCoalesces(t *testing.T) {
	source := &Source{}
	t.Cleanup(source.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	matching := jobdb.Route{JobType: "build", TaskType: "test"}
	otherTask := jobdb.Route{JobType: "build", TaskType: "ship"}
	slow := source.SubscribeRoutes(ctx, []string{"project"}, []jobdb.Route{matching})
	source.Publish("project", matching)
	fast := source.SubscribeRoutes(ctx, []string{"project"}, []jobdb.Route{matching, matching})
	body := source.SubscribeRoutes(ctx, []string{"project"}, []jobdb.Route{{JobType: "build"}})
	wrongTask := source.SubscribeRoutes(ctx, []string{"project"}, []jobdb.Route{otherTask})
	wrongTenant := source.SubscribeRoutes(ctx, []string{"outside"}, []jobdb.Route{matching})
	otherInstance := (&Source{}).SubscribeRoutes(ctx, []string{"project"}, []jobdb.Route{matching})
	finished := make(chan struct{})
	go func() {
		source.Publish("project", matching)
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("publisher waited for slow subscriber")
	}
	require.Len(t, slow, 1)
	require.Len(t, fast, 1)
	require.Equal(t, matching, (<-fast).Route)
	require.Empty(t, body)
	require.Empty(t, wrongTask)
	require.Empty(t, wrongTenant)
	require.Empty(t, otherInstance)
	cancel()
	select {
	case _, open := <-fast:
		require.False(t, open)
	case <-time.After(time.Second):
		t.Fatal("canceled stream stayed open")
	}
	require.Eventually(t, func() bool { return !source.Interested("project", matching) }, time.Second, time.Millisecond)
}

func TestSourceCloseStopsMultiRouteSubscription(t *testing.T) {
	source := &Source{}
	stream := source.SubscribeRoutes(t.Context(), []string{"first", "second"}, []jobdb.Route{{JobType: "build"}, {JobType: "run"}})
	all, err := source.SubscribeWorkHints(t.Context())
	require.NoError(t, err)
	source.Close()
	source.Close()
	_, open := <-stream
	require.False(t, open)
	_, open = <-all
	require.False(t, open)
}
