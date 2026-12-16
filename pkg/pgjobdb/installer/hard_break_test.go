package installer_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	pgjobdbinstaller "github.com/colony-2/pgjobdb/pkg/pgjobdb/installer"
)

func TestInstallerRejectsInvalidSchemaName(t *testing.T) {
	inst := pgjobdbinstaller.Installer{DB: new(sql.DB), Schema: `bad;DROP TABLE jobs`}
	if err := inst.Apply(celltest.Context(context.Background())); err == nil ||
		!strings.Contains(err.Error(), "invalid schema name") {
		t.Fatalf("expected invalid schema name, got %v", err)
	}
}

func TestInstallerRejectsAlternateSchema(t *testing.T) {
	inst := pgjobdbinstaller.Installer{DB: new(sql.DB), Schema: "alternate"}
	if err := inst.Apply(celltest.Context(context.Background())); err == nil ||
		!strings.Contains(err.Error(), "unsupported schema") {
		t.Fatalf("expected unsupported schema error, got %v", err)
	}
}
