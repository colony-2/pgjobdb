package projectfixture

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"testing"

	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func ServingLogin(t testing.TB, operator *sql.DB, operatorDSN string) (role, servingDSN string, grantBase func()) {
	t.Helper()
	var secret [24]byte
	_, err := rand.Read(secret[:])
	require.NoError(t, err)
	role = "fixture_serving_" + hex.EncodeToString(secret[:8])
	password := hex.EncodeToString(secret[8:])
	quoted := pq.QuoteIdentifier(role)
	_, err = operator.Exec(`CREATE ROLE ` + quoted + ` LOGIN PASSWORD ` + pq.QuoteLiteral(password))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := operator.Exec(`REASSIGN OWNED BY ` + quoted + ` TO CURRENT_USER; DROP OWNED BY ` + quoted + `; DROP ROLE ` + quoted)
		require.NoError(t, err)
	})
	uri, err := url.Parse(operatorDSN)
	require.NoError(t, err)
	uri.User = url.UserPassword(role, password)
	grantBase = func() {
		t.Helper()
		_, err := operator.Exec(`GRANT USAGE ON SCHEMA pgjobdb TO ` + quoted + `;
			GRANT CREATE ON SCHEMA public TO ` + quoted + `;
			ALTER TABLE public.jobdb_chapter_stories OWNER TO ` + quoted + `;
			ALTER TABLE public.jobdb_chapter_chapters OWNER TO ` + quoted + `;
			ALTER TABLE public.jobdb_chapter_artifacts OWNER TO ` + quoted + `;
			ALTER TABLE public.jobdb_schemas OWNER TO ` + quoted + `;
			GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA pgjobdb,public TO ` + quoted + `;
			GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA pgjobdb,public TO ` + quoted)
		require.NoError(t, err)
	}
	return role, uri.String(), grantBase
}
