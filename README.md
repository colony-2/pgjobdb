# pgjobdb

`pgjobdb` provides a typed Postgres scheduler and a JobDB workflow runtime.
The scheduler owns PostgreSQL state and uses JobDB's public goal/dependency types;
the runtime adapter uses JobDB's core and Postgres chapter and schema stores.

Import `github.com/colony-2/pgjobdb/pkg/pgjobdb/runtime` to use the JobDB
workflow runtime on Postgres. Its `NewSQLDB(ctx, db, cfg)` constructor wraps a
caller-owned `*sql.DB`; `OpenDSN(ctx, dsn, cfg)` owns the connection. Both
require a `BlobStoreURI` for chapter artifacts. Call `Close` when finished.

Prepare storage explicitly before opening a runtime. Constructors and server
startup verify scheduler format 18 and project installation protocol 1; they never
install, convert or seed projects. Every writer requires a real catalog project
ID. See [PostgreSQL projects](docs/projects.md) for fresh installation, project
adoption, inventory/fencing obligations, administration and durable first-use
admission. Current pgjobdb does not convert other database formats. Unsupported,
damaged or occupied unmarked storage is refused without changes.

The `github.com/colony-2/pgjobdb/pkg/pgjobdb` package exposes typed scheduler
operations. Its `installer` subpackage installs and verifies the embedded
Postgres schema. The `runtime` subpackage adapts those operations to JobDB's
public workflow core. Applications using another backend can import only that
backend and JobDB core.

The `cmd/jobdb` executable adds `direct` and `serve` commands to JobDB's base
SQLite, toy, and healthcheck CLI. Build or run it from this repository to serve
the Postgres runtime:

```sh
go run ./cmd/jobdb direct --postgres-dsn "$JOBDB_POSTGRES_DSN" --blob-store-uri 'blobfs:///tmp/jobdb-blobs'
```

## Cells

Every submitted job requires an explicitly registered cell name. Submission never
creates cells; `cellRepo` optionally asserts the existing repository. Cell names are
unique and mutable; IDs and job repository snapshots are stable. PATCH supports
repo, name, description, and metadata updates. Cells are retired rather than deleted.
Retirement blocks new work. Restoring a retired cell makes it eligible for new
work again without reviving old jobs. Cell archive and unarchive are no longer
available; historical archive markers remain in storage and do not affect work.

Normal execution leases can explicitly register cells with `lease.CreateCell`.
Delegated leases require a `cells.create` name selector. Creation is restricted to
the lease's tenant and does not expand its job-submission scope.

```sh
jobdb cell create --tenant "$PROJECT_ID" --name root --repo github.com/acme/root --url http://localhost:8080
jobdb cell create --tenant "$PROJECT_ID" --name payments --repo github.com/acme/payments --url http://localhost:8080
```

See [cells](docs/cells.md) for API, authorization, transaction guarantees, and the
fresh-state cutover. `root` is an ordinary name with no special authority or
rename restrictions. The `create-root` command has been removed.

## JobDB consumer API

The current dependency is JobDB `v0.0.99-0.20261126174656-857ac1ada983`.
The PostgreSQL HTTP server uses the consumer API: candidate PUT is unregistered,
and this executable no longer registers `goals add-candidate`. Choose primary goal
membership at submission with an explicit destination job ID, or use a shared-goal
restart. Goal reads/lists, candidates, waits and explicit failure remain available.
Embedders should accept `ConsumerRuntime`, `ConsumerGoalRuntime` or `JobRunReader`
as appropriate and explicitly preserve any supported optional ports in decorators.
Native adapters and SQL also remove goal attachment. Input and artifact attachment
remain available. The installer converts formats 9–12 to the retained-job contract.
Engine submission returns a `workflow.JobHandle`; use its `JobKey`
for job operations and `GoalID` for goal dependencies. Engine restart submission
takes `SubmitRestartJobRequest{Job: ...}` and also returns a handle. Restarts
inherit the source job's metadata. Goal and pending-dependency discovery are
available through both direct and HTTP runtimes.

Ordinary runtime job lists return compact summaries using one cell-registry
snapshot per requested tenant and one row query per page. They retain full metadata, status, stored route, primary goal ID,
payload revision, and a small pending-wait summary. Use `GetJob` for payloads,
execution state, prerequisite lists, completion
text, and dependency explanations. The native scheduler exposes this path as
`ListJobSummaries`; its existing `ListJobs` detail API remains available. See
[compact job lists](docs/compact-job-lists.md) for schema updates, verification,
and query plans.

Bounded `PollWork` and first-page `ListJobs` with `AvailableRoutes` can retry
promptly on a matching submit or dependency settlement from the same runtime
instance. Hints are tenant- and route-scoped, best effort, and sent after commit.
Listing is advisory and does not acquire a lease. Safety polling still handles
timed availability, missed or dropped hints, array waiters outside the bounded
lookup, bulk deletion without a small explicit ID set, and work from other
runtime instances. Existing format-18 storage needs no migration.

JobDB supports versioned execution scopes, deferred task input construction,
and scope-based restarts through `workflow.ExecutionWorker`. See the
[pgjobdb integration guide](GUIDE-PGJOBDB-EXECUTION-SCOPES.md) for consumer cutover,
server upgrades, and dependency-deadline behavior. JobDB now uses only the
versioned execution runner: direct `JobWorker.Run` implementations take
`ExecutionContext`, and callbacks use `ExecutionWorker`. Task declarations require
stable sites, contract versions, valid JSON commands, and deferred input builders.
Execution protocol 3 requires a fresh-job cutover: delete pre-cutover workflow
jobs, including those with protocol 1 or 2 execution histories, before deployment.
See the [legacy-runner removal review](REVIEW-Legacy-Runner-Removal.md) for the
pgjobdb migration and verification coverage.

Job goals support shared restart candidates, explicit goal failure, and durable
job/goal dependency waits through both direct and HTTP runtimes. Each job has an
immutable primary goal ID on its active row and retained facts. Successful
completion resolves an open goal and its waits in the scheduler transaction;
ordinary failed attempts leave the goal open. Recovery requires no nonterminal
member. Explicit failure atomically publishes a protected archived record with a
frozen membership snapshot. See [retained goals and conversion](docs/retained-goals.md)
for storage, protected readers, historical mapping and operator reports.

Job deletion hides jobs, revokes leases, and cancels unfinished work while
retaining identity, history, and artifacts. The runtime supports embedded and
HTTP deletion, hidden-inclusive history listings, and available-route discovery.
See the [upgrade and deletion review](REVIEW-PGJOBDB-JOB-DELETION.md) for the pinned
version, storage behavior, installer requirements, and opt-in timeout defaults.

## Crash concern and ready work

Native polling, targeted lease acquisition, and external-task claims require
`jobs_with_status.status = 'READY'`. A `CRASH_CONCERN` job cannot bypass this
classification through an alternate route. Acquisition still locks the base job
row with `FOR UPDATE ... SKIP LOCKED`.

The default crash allowance is five remaining expired execution-lease recoveries.
A fresh claim keeps five; recovery claims install 4/3/2/1/0. The final live lease
remains ACTIVE until expiry. Successful ordinary rescheduling assigns the current
default. `pgjobdb.set_crash_concern_threshold` changes future assignments without
rebasing existing credit or reviving exhausted jobs. Resource waits bind their
own allowance and preserve completed work. An operator can restore scheduling
eligibility through `WorkflowRuntime.ClearCrashConcern`, or:

```sh
jobdb jobs clear-crash-concern -t TENANT JOB_ID --reason 'worker issue fixed'
```

The REST endpoint is `POST /v1/tenants/{tenantId}/jobs/{jobId}/clear-crash-concern`
with a JSON body such as `{"reason":"worker issue fixed","workerId":"operator"}`;
`{}` is also valid. Success returns `204`, missing jobs return `404`, and live,
completed, cancelled, or hidden jobs return `409`. Delegated lease credentials
cannot call this operator endpoint. `reset-crash-concern` is a CLI alias.

Native Go callers can use `pgjobdb.ClearCrashConcern(ctx, db, req)` with a
`jobdb.ClearCrashConcernRequest`. It accepts a database or borrowed transaction,
locks the job, checks eligibility, and calls the existing traced
`pgjobdb.clear_crash_concern` SQL operation atomically. Only the consecutive
expiration count is reset; history, routing, dependencies, availability,
deadlines, and lifetime expiration statistics remain intact. The old lease stays
invalid. Normal acquisition reclaims it with a new lease and advances the count
from zero to one. Repeating the clear while inactive succeeds; a concurrent live
lease causes `jobdb.ErrConflict`. No schema migration is required for this API.

The acquisition fix itself changes functions rather than the database format.
Canonical lease history is included in fresh format-12 installations.

See [canonical lease history](docs/lease-events.md) for the native API, pagination,
retention semantics and installation requirements.

## Container image

Tagged pgjobdb releases publish Linux AMD64 and ARM64 images at
`ghcr.io/colony-2/pgjobdb:<release-tag>`. The image runs `/jobdb serve`, with
a fixed stateless Postgres and remote blob-store configuration. It runs as
UID/GID `65532:65532`, supports a read-only root filesystem, and exposes
`GET /healthz` with a container health check.

Set `JOBDB_POSTGRES_DSN`, `JOBDB_BLOB_STORE_URI` (an `s3://`, `gs://`, or
`azblob://` URI), and either `JOBDB_LEASE_TOKEN_SIGNING_KEY` or
`JOBDB_LEASE_TOKEN_SIGNING_KEY_FILE`. The signing key must be base64 encoded
and decode to at least 32 bytes. Optional `JOBDB_LISTEN` defaults to
`0.0.0.0:8080`, and `JOBDB_MAX_INLINE_ARTIFACT_BYTES` defaults to `4096`.

```sh
docker run --rm --read-only --tmpfs /tmp:rw,noexec,nosuid,size=64m \
  --publish 8080:8080 \
  --env JOBDB_POSTGRES_DSN \
  --env JOBDB_BLOB_STORE_URI='s3://jobdb-artifacts?region=us-east-1' \
  --env JOBDB_LEASE_TOKEN_SIGNING_KEY \
  ghcr.io/colony-2/pgjobdb:<release-tag>
```

The image release and its Postgres/MinIO smoke test are defined in this repo.
The base JobDB release publishes only its SQLite and toy CLI artifacts.

The repository layout follows JobDB's module: public Go packages live under
`pkg/pgjobdb`, while the module root holds documentation and module metadata.

See [submission availability](docs/submission-availability.md) for the supported
interval, microsecond scheduling, replay identity, and application/SQL update requirements.

Run the current checks with:

```sh
GOWORK=off go test -tags=integration -p 1 ./...
```

The JobDB dependency is pinned to a published compatible commit. Use `GOWORK=off` when
verifying that release so a local workspace cannot substitute another checkout.

Publish the JobDB core and base CLI version first, then this pgjobdb module.
