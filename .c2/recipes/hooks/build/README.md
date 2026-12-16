# Native verification

`verify.yaml` is a repository-local `c2.build-hook/v1` hook. It uses the supported
legacy recipe input boundary without an input schema so optional settings can be
absent, null, or native/value artifacts. Do not add `schema_version: 2` without
migrating and testing that input boundary: v2 rejects undeclared caller fields.
Request, target-directory and settings text are never interpolated into commands.
Checks always select packages from the candidate root.

Each named const operation independently declares pinned Go 1.26.1, Python and Git.
`verify.py` creates its own temporary module file, module/build caches, binaries,
home and temporary directory. It preserves scoped Git environment only during
compilation. Compilation explicitly sets `GOWORK=off` and clears inherited `GOFLAGS` so neither a workspace nor an overlay can substitute candidate dependencies. Named pass/fail/skip counts are retained; any skipped native test fails its behavior.
Tests receive an environment allowlist without C2J, Pulse, JobDB,
cloud or inherited test-endpoint settings. Tests run as the current non-root user,
or UID/GID 65534 when the worker is root; supplementary groups are cleared.
Tests use `LANG=LC_ALL=C.UTF-8` so embedded initdb creates UTF-8 databases
regardless of a worker's C/POSIX locale. The chosen locale is recorded in evidence.
No Docker or remote CI is invoked. CGO is disabled; this hook does not run the race detector.

The four lanes cover service-free checks, installer/project tests on PostgreSQL,
runtime conformance, and the remaining runtime/CLI integration suite. The
runtime lane builds the candidate CLI and requires a passing Go test event for
`TestPostgresFormat18FreshInitializeAndRun`, current-format reopen, and invalid
storage refusal. A missing test, missing setup, skip, or failure is not a pass.
The tests use only disposable fresh format-18 databases and invalid fixtures.
