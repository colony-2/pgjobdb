package installer

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestRetirementPublicationReceiptIdentity(t *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), time.Minute)
	defer cancel()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	dir := t.TempDir()
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().Port(uint32(port)).RuntimePath(filepath.Join(dir, "runtime")))
	require.NoError(t, pg.Start())
	t.Cleanup(func() { require.NoError(t, pg.Stop()) })

	baseDSN := fmt.Sprintf("host=127.0.0.1 port=%d sslmode=disable", port)
	operator, err := sql.Open("postgres", baseDSN+" dbname=postgres user=postgres password=postgres")
	require.NoError(t, err)
	defer operator.Close()
	_, err = operator.ExecContext(ctx, `CREATE ROLE receipt_writer LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD 'disposable'`)
	require.NoError(t, err)
	_, err = operator.ExecContext(ctx, `CREATE DATABASE receipt_template`)
	require.NoError(t, err)
	_, err = operator.ExecContext(ctx, `GRANT CREATE ON DATABASE receipt_template TO receipt_writer`)
	require.NoError(t, err)
	writerDSN := baseDSN + " user=receipt_writer password=disposable dbname="
	fixture := os.Getenv("PGJOBDB_TEST_FORMAT17_FIXTURE")
	require.NotEmpty(t, fixture, "build the pinned format-17 fixture runner before running this test")
	command := exec.CommandContext(ctx, fixture, "-test.v", "-test.run=^TestPrepareFrozenFormat17Fixture$")
	command.Env = append(os.Environ(), "FIXTURE_DSN="+writerDSN+"receipt_template", "FIXTURE_ACTION=fresh")
	output, err := command.CombinedOutput()
	require.NoError(t, err, "%s", output)

	const lower = `{"jobKey":{"jobId":"123","tenantId":"true"},"cellId":"cell","extra":{"any":null}}`
	const upper = `{"JobKey":{"jobId":"123","tenantId":"true"},"CellID":"cell","extra":42}`
	type receiptCase struct {
		name     string
		receipt  any
		ordinary bool
		defect   string
		blocker  string
	}
	cases := []receiptCase{
		{name: "lowercase", receipt: lower},
		{name: "stock", receipt: upper},
		{name: "ordinary_null", ordinary: true},
	}
	invalid := func(name string, receipt any) {
		cases = append(cases, receiptCase{name: name, receipt: receipt, blocker: "invalid_publication"})
	}
	invalid("selected_null", nil)
	invalid("json_null", `null`)
	invalid("scalar", `"receipt"`)
	invalid("array", `[{}]`)
	invalid("missing_job_key", `{"cellId":"cell"}`)
	invalid("non_object_job_key", `{"jobKey":["123","true"],"cellId":"cell"}`)
	invalid("crossed_job_key", `{"JobKey":{"jobId":"123","tenantId":"true"},"cellId":"cell"}`)
	invalid("crossed_cell_key", `{"jobKey":{"jobId":"123","tenantId":"true"},"CellID":"cell"}`)
	invalid("extra_null_job_key", `{"jobKey":{"jobId":"123","tenantId":"true"},"cellId":"cell","JobKey":null}`)
	invalid("extra_null_cell_key", `{"JobKey":{"jobId":"123","tenantId":"true"},"CellID":"cell","cellId":null}`)
	invalid("both_agree", `{"JobKey":{"jobId":"123","tenantId":"true"},"CellID":"cell","jobKey":{"jobId":"123","tenantId":"true"},"cellId":"cell"}`)
	invalid("both_conflict", `{"JobKey":{"jobId":"other","tenantId":"true"},"CellID":"other","jobKey":{"jobId":"123","tenantId":"true"},"cellId":"cell"}`)
	invalid("missing_job_id", `{"jobKey":{"tenantId":"true"},"cellId":"cell"}`)
	invalid("missing_tenant_id", `{"JobKey":{"jobId":"123"},"CellID":"cell"}`)
	invalid("missing_cell_id", `{"JobKey":{"jobId":"123","tenantId":"true"}}`)
	invalid("numeric_job_id_equal_as_text", `{"jobKey":{"jobId":123,"tenantId":"true"},"cellId":"cell"}`)
	invalid("boolean_tenant_id_equal_as_text", `{"JobKey":{"jobId":"123","tenantId":true},"CellID":"cell"}`)
	invalid("null_job_id", `{"JobKey":{"jobId":null,"tenantId":"true"},"CellID":"cell"}`)
	invalid("object_tenant_id", `{"jobKey":{"jobId":"123","tenantId":{}},"cellId":"cell"}`)
	invalid("array_cell_id", `{"JobKey":{"jobId":"123","tenantId":"true"},"CellID":["cell"]}`)
	invalid("wrong_job_id", `{"JobKey":{"jobId":"124","tenantId":"true"},"CellID":"cell"}`)
	invalid("wrong_tenant_id", `{"jobKey":{"jobId":"123","tenantId":"false"},"cellId":"cell"}`)
	invalid("wrong_cell_id_case", `{"JobKey":{"jobId":"123","tenantId":"true"},"CellID":"Cell"}`)
	for _, defect := range []struct{ name, sql string }{
		{"unpublished", `UPDATE pgjobdb.job_preparations SET published=false`},
		{"missing_facts", `DELETE FROM pgjobdb.jobs; DELETE FROM pgjobdb.job_facts`},
		{"self_restart", `UPDATE pgjobdb.job_preparations SET prior_job_id=job_id`},
		{"cell_disagreement", `UPDATE pgjobdb.job_preparations SET cell_id='other'`},
		{"repo_disagreement", `UPDATE pgjobdb.job_preparations SET cell_repo='example.test/other'`},
		{"parent_disagreement", `UPDATE pgjobdb.job_preparations SET parent_job_id='other'`},
		{"non_array_dependencies", `UPDATE pgjobdb.job_preparations SET dependencies='{}'`},
		{"blank_descriptor", `UPDATE pgjobdb.job_preparations SET descriptor=' '`},
	} {
		category := "invalid_publication"
		if defect.name == "unpublished" {
			category = "unpublished_preparation"
		}
		receipt := upper
		if defect.name == "cell_disagreement" {
			receipt = `{"JobKey":{"jobId":"123","tenantId":"true"},"CellID":"other"}`
		}
		cases = append(cases, receiptCase{name: defect.name, receipt: receipt, defect: defect.sql, blocker: category})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := operator.ExecContext(ctx, `CREATE DATABASE receipt_case TEMPLATE receipt_template`)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := operator.ExecContext(ctx, `DROP DATABASE receipt_case WITH (FORCE)`)
				require.NoError(t, err)
			})
			pool, err := sql.Open("postgres", writerDSN+"receipt_case")
			require.NoError(t, err)
			defer pool.Close()
			pool.SetMaxIdleConns(0)
			_, err = pool.ExecContext(ctx, `INSERT INTO pgjobdb.cells
			 (tenant_id,cell_id,name,repo,state,description,metadata,revision,created_at_ns,updated_at_ns)
			 VALUES ('true','cell','cell','example.test/cell','ACTIVE','','{}','r',1,1),
			 ('true','other','other','example.test/other','ACTIVE','','{}','r',1,1);
			 INSERT INTO pgjobdb.job_facts(tenant_id,job_id,job_type,cell_id,cell_name,cell_repo,goal_id,goal_origin,goal_created_at)
			 VALUES ('true','123','work','cell','cell','example.test/cell','goal',true,now());
			 INSERT INTO pgjobdb.jobs(tenant_id,job_id,goal_id) VALUES ('true','123','goal');
			 INSERT INTO pgjobdb.job_client_state(tenant_id,job_id,revision,initial_payload_digest)
			 VALUES ('true','123',0,'digest');`)
			require.NoError(t, err)
			var selected any = "goal"
			if tc.ordinary {
				selected = nil
			}
			_, err = pool.ExecContext(ctx, `INSERT INTO pgjobdb.job_preparations
			 (tenant_id,job_id,goal_id,request_id,share_goal,descriptor,dependencies,published,requested_cell,requested_repo,
			 cell_id,cell_name,cell_repo,parent_job_id,selected_goal_id,receipt)
			 VALUES ('true','123','goal','request',false,'descriptor','[]',true,'cell','example.test/cell',
			 'cell','cell','example.test/cell','',$1,$2::jsonb)`, selected, tc.receipt)
			require.NoError(t, err)
			if tc.defect != "" {
				_, err = pool.ExecContext(ctx, tc.defect)
				require.NoError(t, err)
			}
			_, err = pool.ExecContext(ctx, `UPDATE pgjobdb.job_preparations SET receipt=$1::jsonb`, `{`)
			var pgErr *pq.Error
			require.ErrorAs(t, err, &pgErr)
			require.Equal(t, pq.ErrorCode("22P02"), pgErr.Code, "invalid JSON cannot be stored in JSONB")

			inventory, err := (Installer{DB: pool}).CheckGoalRetirement(ctx)
			require.NoError(t, err)
			require.True(t, inventory.Complete)
			require.Equal(t, 17, inventory.SourceFormat)
			if tc.blocker == "" {
				require.True(t, inventory.Clear(), "%s", inventory.Blockers)
			} else {
				require.Len(t, inventory.Blockers, 1)
				var blocker struct{ Category, TenantID, JobID, RequestID string }
				require.NoError(t, json.Unmarshal(inventory.Blockers[0], &blocker))
				require.Equal(t, tc.blocker, blocker.Category)
				require.Equal(t, "true", blocker.TenantID)
				require.Equal(t, "123", blocker.JobID)
				require.Equal(t, "request", blocker.RequestID)
			}

			writer, err := pool.Conn(ctx)
			require.NoError(t, err)
			defer writer.Close()
			reader, err := pool.Conn(ctx)
			require.NoError(t, err)
			defer reader.Close()
			_, err = operator.ExecContext(ctx, `ALTER DATABASE receipt_case ALLOW_CONNECTIONS false`)
			require.NoError(t, err)
			pgErr = nil
			require.ErrorAs(t, pool.PingContext(ctx), &pgErr)
			require.Equal(t, pq.ErrorCode("55000"), pgErr.Code)
			var marker int
			var before, after sql.NullString
			snapshot := `SELECT i.format_version,p.receipt::text FROM pgjobdb.installation i CROSS JOIN pgjobdb.job_preparations p`
			require.NoError(t, reader.QueryRowContext(ctx, snapshot).Scan(&marker, &before))
			require.Equal(t, 17, marker)

			var staged bytes.Buffer
			called := false
			result, err := applyRetirement(ctx, writer, &staged, inventory.DatabaseOID, func(*sql.Tx, CommitConfirmation) error {
				called = true
				return nil
			})
			var report retirementReport
			require.NoError(t, json.Unmarshal(staged.Bytes(), &report), "applyRetirement error: %v", err)
			require.NotNil(t, report.Inventory)
			independentJSON, marshalErr := json.Marshal(inventory)
			require.NoError(t, marshalErr)
			lockedJSON, marshalErr := json.Marshal(report.Inventory)
			require.NoError(t, marshalErr)
			require.JSONEq(t, string(independentJSON), string(lockedJSON))
			wantFormat := 17
			if tc.blocker == "" {
				require.NoError(t, err)
				require.True(t, called)
				require.True(t, result.Committed)
				wantFormat = 18
			} else {
				require.ErrorContains(t, err, "locked retirement inventory does not authorize")
				require.False(t, called)
				require.False(t, result.Committed)
			}
			require.NoError(t, reader.QueryRowContext(ctx, snapshot).Scan(&marker, &after))
			require.Equal(t, wantFormat, marker)
			require.Equal(t, before, after)
			t.Logf("format %d, locked and read-only inventory agree, receipt unchanged (blocker: %q)", marker, tc.blocker)
		})
	}
}
