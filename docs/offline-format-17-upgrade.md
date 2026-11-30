# Offline upgrade to PostgreSQL format 17

Format 17 adds local cell configuration. The migration creates empty cell
storage; it does not copy or rewrite tenant snapshots or their revisions.
Existing cell identities, jobs, catalog contents, project admission and guard
bindings are preserved. For a project installation, the new table receives
the same write and truncate guards as the existing project-owned stores. The
installer records the transition without rewriting the old receipt or any
format-16 project upgrade certificate.

1. Back up the database and rehearse the upgrade and restore on an isolated
   copy. Use the same database and PostgreSQL roles for preflight and migration.
2. Schedule an offline window. Stop all workers, servers and other writers,
   including independent project catalog and shared-store clients. Drain active
   leases. Keep the deployment stopped until verification is complete.
3. Inspect with `jobdb direct check-migrate --postgres-dsn "$DSN"`. This
   preflight is read-only and advisory. For a format-16 database the phase path
   is `[16,17]`. Older supported formats go through their original steps before
   the new one; see the [format-16 runbook](offline-format-16-upgrade.md) for
   those steps.
4. Run `jobdb direct migrate --postgres-dsn "$DSN" --report-file "$NEW_REPORT"`.
   Use a new report path. The installer excludes writers and stages the report
   before commit. Require a successful commit confirmation, not just the report
   file. A report write failure rolls back the migration. If the outcome is
   uncertain, inspect the database before retrying; a valid format-17 target is
   a verified no-op on rerun.
5. Reopen against format 17 and validate tenant and project access before
   restarting clients. `Apply` and runtime startup do not upgrade an existing
   database. A scheduler-only installation still needs explicit project
   initialization before it can host the workflow runtime.

## Configuration revisions

Tenant administration still reads and changes tenant values only. A cell
administrator must have the verified tenant action for the immutable tenant ID.
Project or cell authority alone does not grant configuration access. Cell writes
also require project write admission.

Read the cell administration endpoint for the **local revision**. Send that
revision as a strong `If-Match` on set and remove. Without the header the server
returns `428`; a stale or effective revision returns `412`. The local revision
persists after removing the last override. Do not use the lease response's ETag
as a cell write condition.

The unchanged lease configuration endpoint reads **effective configuration**.
For an authorized owning job or task lease it overlays the retained owning
cell's values on the current tenant snapshot by key presence, including JSON
`null`. Renaming a cell does not change ownership. Removing an override reveals
the current tenant value, or leaves the key absent if the tenant has no value.
Without local keys (or without a retained cell ID) the lease sees the tenant
snapshot and tenant revision. These values are not secrets or permissions.
