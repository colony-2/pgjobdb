# Resource waits and crash credit

`workflow.EAGAINWait(ctx, options...)` suspends the unfinished attempt when a
resource is temporarily unavailable. Completed work, original durable input,
selected task implementation and original deadlines survive the wait. It does
not enter ordinary retry/catch paths or create a new recipe attempt.

The PostgreSQL adapter implements JobDB resource protocol 1 with durable exact
receipts. The default policy waits two seconds, doubles subsequent waits up to
30 seconds, samples 20% jitter, and binds the configured crash allowance on the
first accepted wait for an invocation/attempt/reason. Options can choose an
initial wait, growth, maximum, explicit zero jitter and a positive int64 crash
allowance. There is no resource retry ceiling. An invocation can be 16 KiB;
sequences use digest indexing and compare the full retained key.

Each accepted transaction validates the current lease, route/task generation,
immutable chapter checkpoint and payload revision. It binds policy/allowance,
samples once, selects the continuation, updates the payload once, assigns credit,
records the exact wake/receipt and releases the lease atomically. An exact retry
returns the original receipt before reading current lease, default or checkpoint
state. A changed binding rejects. Receipts survive completion and soft deletion;
actual identity cleanup removes them.

PostgreSQL indexes an upward-rounded microsecond wake while retaining exact
nanoseconds and immutable receipt bytes. Polling, targeted/task acquisition,
external successful completion and append cannot bypass the full resource wake.
An earlier original deadline independently admits job timeout handling. That
route remains recoverable after repeated handler crashes at zero credit; it
never grants task-body or append admission or refills the balance.

Crash credit counts remaining expired execution-lease recoveries. At the default
five, the initial claim keeps five; successive successful recovery claims install
4, 3, 2, 1 and 0. The final live zero lease remains ACTIVE and renewable. After its
expiry, body execution is blocked. Reads, renewal, waiting, child submission,
receipt replay and existing-job append never refill credit. Internal append
leases retain their expiry exemption. Lifetime expiry statistics stay separate.

`pgjobdb.set_crash_concern_threshold(positive_integer)` now sets the default for
future assignments. Fresh generations, ordinary successful reschedules and
guarded crash clearing use that default. Existing credit and bound resource
policies do not change. Raising the default does not revive exhausted jobs;
use guarded clearing after diagnosing the failure.

## Existing databases

Fresh runtimes require [explicit project initialization](projects.md) on format 18.
Valid prepared format-18 databases retain their budgets and receipts on reopen.
This release refuses unsupported storage rather than converting balances.
