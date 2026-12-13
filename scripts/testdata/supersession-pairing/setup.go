package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"io"
	"strings"

	"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"
	"github.com/lib/pq"
)

func initializePairingDatabase(ctx context.Context, operator *sql.DB, operatorDSN string) (string, error) {
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", err
	}
	role := "pairing_service_" + hex.EncodeToString(suffix[:])
	quoted := pq.QuoteIdentifier(role)
	if _, err := operator.ExecContext(ctx, `CREATE ROLE `+quoted+` LOGIN`); err != nil {
		return "", err
	}
	if _, err := projects.InitializeWithOptions(ctx, operator, strings.Repeat("1", 64), io.Discard, projects.SupersessionOptions{RuntimeRole: role}); err != nil {
		return "", err
	}
	return operatorDSN + " user=" + role + " password=''", nil
}
