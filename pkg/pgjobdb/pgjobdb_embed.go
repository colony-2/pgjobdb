package pgjobdb

import (
	_ "embed"

	"github.com/colony-2/pgjobdb/pkg/pgjobdb/internal/installation"
)

//go:embed pgjobdb.sql
var baseSQL string

// SQL initializes only an empty database. Existing storage must be opened or
// verified through the installer or runtime, not by replaying this program.
var SQL = "BEGIN ISOLATION LEVEL READ COMMITTED;\n" + TransactionSQL + "\nCOMMIT;"

// TransactionSQL is the guarded bootstrap for a caller's read-committed transaction.
var TransactionSQL = installation.LockSQL + ";\n" + installation.FreshGuardSQL + baseSQL
