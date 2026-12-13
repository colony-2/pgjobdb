package installer_test

import (
	"context"
	"database/sql"
	"io"
	"os"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/pgjobdb/internal/projectfixture"
	"github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
	pgruntime "github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime"
	"github.com/stretchr/testify/require"
)

func TestPrepareFrozenFormat17Fixture(t *testing.T) {
	require.Equal(t, 17, installer.FormatVersion)
	dsn := os.Getenv("FIXTURE_DSN")
	require.NotEmpty(t, dsn)
	database, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	defer database.Close()
	ctx := celltest.Context(context.Background())
	install := installer.Installer{DB: database}
	switch os.Getenv("FIXTURE_ACTION") {
	case "migrate":
		require.NoError(t, install.Migrate(ctx))
	case "fresh":
		require.NoError(t, install.Apply(ctx))
	case "seed-artifact":
		require.NoError(t, projectfixture.Prepare(ctx, database))
		seedArtifact(t, ctx, dsn, true)
	case "read-artifact":
		seedArtifact(t, ctx, dsn, false)
	case "verify":
	default:
		t.Fatal("unknown fixture action")
	}
	require.NoError(t, install.Verify(ctx))
}

func seedArtifact(t *testing.T, ctx context.Context, dsn string, write bool) {
	store := os.Getenv("FIXTURE_ARTIFACT_STORE")
	require.NotEmpty(t, store)
	runtime, err := pgruntime.OpenDSN(ctx, dsn, pgruntime.Config{BlobStoreURI: "blobfs://" + store, MaxInlineArtifactBytes: 1})
	require.NoError(t, err)
	defer runtime.Close(ctx)
	key := jobdb.JobKey{TenantId: "c2", JobId: "restore-fixture"}
	payload := []byte{242, 0, 127, 255, 8, 17}
	if write {
		handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
			TenantId: key.TenantId, JobID: key.JobId, Cell: "restore", CellRepo: "example.test/restore", JobType: "work",
			Data: jobdb.NewTaskDataOrPanic("fixture", jobdb.NewArtifactFromBytes("sample.bin", payload)),
		}})
		require.NoError(t, err)
		require.Equal(t, key, handle.JobKey)
	}
	job, err := runtime.GetJob(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "restore", job.Cell)
	chapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key})
	require.NoError(t, err)
	require.Len(t, chapter.Artifacts, 1)
	artifact, err := runtime.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Name: "sample.bin", Digest: chapter.Artifacts[0].Digest})
	require.NoError(t, err)
	stream, err := artifact.Open()
	require.NoError(t, err)
	defer stream.Close()
	actual, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.Equal(t, payload, actual)
	t.Log("format 17 public exact job, initial chapter, and binary artifact read verified")
}
