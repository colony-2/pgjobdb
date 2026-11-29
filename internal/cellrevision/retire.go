package cellrevision

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

// HasForbiddenTagByte detects the malformed quoted tags that the pinned
// JobDB retire preflight would otherwise compare as stale revisions.
func HasForbiddenTagByte(header string) bool {
	if len(header) < 3 || header[0] != '"' || header[len(header)-1] != '"' {
		return false
	}
	for _, ch := range []byte(header[1 : len(header)-1]) {
		if ch <= ' ' || ch == 0x7f {
			return true
		}
	}
	return false
}

func RejectRetireTag(ctx context.Context, key jobdb.CellKey, get func(context.Context, jobdb.CellKey) (jobdb.Cell, error)) error {
	current, err := get(ctx, key)
	if err != nil {
		return err
	}
	if err := jobdb.AuthorizeCell(ctx, key.TenantID, current.ID, "cells.retire"); err != nil {
		return err
	}
	return jobdb.ErrInvalidCell
}
