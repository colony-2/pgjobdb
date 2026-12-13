package installer_test

import (
	"context"
	"database/sql"
	"io"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

type isolatedSupersessionFence struct{ lost chan struct{} }

func (fence isolatedSupersessionFence) ExclusionLost() <-chan struct{}           { return fence.lost }
func (fence isolatedSupersessionFence) Verify(_ context.Context, _ string) error { return nil }

func TestMigrateFrozenSupersessionFixture(t *testing.T) {
	require.Equal(t, 18, installer.FormatVersion)
	dsn := os.Getenv("FIXTURE_DSN")
	require.NotEmpty(t, dsn)
	database, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer database.Close()
	ctx := context.Background()
	writer, err := database.Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	reader, err := database.Conn(ctx)
	require.NoError(t, err)
	defer reader.Close()
	uri, err := url.Parse(dsn)
	require.NoError(t, err)
	name := pq.QuoteIdentifier(strings.TrimPrefix(uri.Path, "/"))
	uri.Path = "/postgres"
	admin, err := sql.Open("postgres", uri.String())
	require.NoError(t, err)
	defer admin.Close()
	_, err = admin.ExecContext(ctx, `ALTER DATABASE `+name+` WITH ALLOW_CONNECTIONS false`)
	require.NoError(t, err)
	defer func() {
		_, err := admin.ExecContext(ctx, `ALTER DATABASE `+name+` WITH ALLOW_CONNECTIONS true`)
		require.NoError(t, err)
	}()
	_, err = (installer.OfflineRetirement{Epoch: "isolated-test", RecoveryPoint: "disposable-fixture",
		Writer: writer, Reader: reader, Fence: isolatedSupersessionFence{lost: make(chan struct{})},
		Inventory: io.Discard, Retained: io.Discard, Retired: io.Discard}).Run(ctx)
	require.NoError(t, err)
}
