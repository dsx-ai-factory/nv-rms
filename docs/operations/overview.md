# Operations Overview

RMS exposes two gRPC services, **`RackManager`** and **`RackManagerV2`**, whose
service definitions come from the `librms` crate in `crates/librms`.
The RPCs are documented by capability across the pages in this section:
[Power Control](power-control.md), [Inventory](inventory.md),
[Firmware](firmware.md), [Switch Management](switch-management.md),
[System Validation](validation.md), and [Utility](utility.md).
For the request and response fields of every RPC, refer to the
[gRPC API reference](../api-reference/index.md).

This page covers the [conventions](#conventions) shared across all of them and
[the async job model](#the-async-job-model) behind the long-running RPCs.

## Conventions

Two conventions run through the whole API:

- **In-band failures.** Business and validation failures are returned as a
  `Failure` status *inside* a successful gRPC response, not as a gRPC error code.
  RMS returns a gRPC error for malformed or unservable requests, such as
  `INVALID_ARGUMENT` for an invalid enum, `NOT_FOUND` for an unknown job, and
  `UNIMPLEMENTED` for an unimplemented method. Each RPC page in the
  [API reference](../api-reference/index.md) lists the gRPC errors verified for
  that RPC.
- **Registered vs. ephemeral targets.** Legacy RPCs look up nodes in RMS's
  in-memory registry by `rack_id` / `node_id`. The public API no longer provides
  node-registration RPCs. "Batch" RPCs
  act on caller-supplied **ephemeral** nodes whose endpoints and credentials
  arrive in the request and are never persisted - matching RMS's
  [stateless model](../overview.md#stateless-with-respect-to-inventory).

Long-running RPCs return a **job ID** immediately and are polled to completion;
they are marked **async** below. Everything else completes inline (**sync**).

## The async job model

Every asynchronous RPC shares one in-memory **`JobTracker`**. Job IDs are UUIDs.

### Lifecycle states

A job moves `Queued` → `Running` → a terminal `Completed` or `Failed`. Terminal
states are never overwritten. A failed job carries a typed error (e.g.
`ClientError`, `Timeout`, `FileNotFound`, `TargetNotFound`, `Unauthenticated`,
`UpdateInProgress`, `InvalidArgument`) as its root cause.

If a worker task exits without recording a terminal state, an RAII guard seals the
job `Failed` ("job task exited before recording a terminal state"); a panic or
abort is likewise sealed as failed. Worker-recorded terminal state is never
clobbered by these fallbacks.

### Node exclusion and capacity

A new job for a `(rack_id, node_id)` is refused while a non-terminal job already
targets that node (`UpdateInProgress`) - this is the "node busy" rejection surfaced
by the update RPCs. There is no queue: the caller retries. The registry retains at
most `max_tracked_jobs` records (default 10,000); at capacity, new job creation
fails until cleanup reopens space. During shutdown, new jobs are refused so RMS
can drain in-flight work.

In a batch RPC, a node refused this way does not fail the request. It is reported
in the response's `node_results` with the reason, and counted in
`stats.failed_nodes`, while every node that *was* admitted still starts. A batch
is failed outright only when no node was admitted at all - so a `Failure` status
on a batch that also lists successful nodes means "some nodes were refused", not
"nothing ran".

A batch admits each `(rack_id, node_id)` only once per request. Naming the same
node twice does not update it twice: the repeat is reported in `node_results`
like any other refused node, either as `duplicate target rack_id/node_id:
{rack_id}/{node_id}` where the batch admits its whole target list up front, or as
the ordinary "node busy" rejection where nodes are admitted one at a time and the
first occurrence already owns the node.

NVSSVT uses the fixed `nvssvt` rack namespace and the DUT's BMC address for
exclusion. RMS refuses another scan for the same BMC while a non-terminal
NVSSVT job targets that BMC.
Per-node scan results retain the request's `node_id`, including duplicate, busy,
and capacity refusals, so callers can correlate each result with its request
entry.

### Parent / child batches

For an asynchronous batch that returns per-node jobs, RMS creates the **parent**
first and attaches one **child** per admitted node before starting the workers.
The batch response's `job_id` identifies the parent. Only a non-terminal
top-level job can accept children. Each child's `parent_job_id` is fixed at
creation. A job is reported as a parent once its `child_job_ids` contains at
least one entry. That list follows admission order.

RMS updates the parent's counts as it admits children and as they change state.
RMS keeps the parent running while it is accepting children. After admission
closes, these counts determine when RMS can assemble the final result, even if
no caller polls the parent.

- All children terminal with no failures → parent `Completed`.
- All children terminal with any failure → parent `Failed`, with a description
  like `Batch complete: {completed}/{total} succeeded, {failed} failed` and a
  `result_json` listing the failed children.
- Otherwise → parent `Running` with a progress description.

A parent finalizes once. Subsequent reads return the recorded terminal state
and `result_json` for as long as the parent is retained.
During shutdown, RMS preserves the child results of a finished batch even if
a status request or the reaper is still assembling its report. RMS can cancel
a batch that is still accepting or updating nodes when the shutdown wait ends.

`GetJobStatus` returns the requested job. For a parent, set
`include_child_job_states` to also return the children RMS still tracks.
`GetSwitchSystemImageJobStatus` returns the single requested switch-image job.

### Retention and cleanup

Terminal jobs are retained for `terminal_job_ttl_seconds` (default 24h), measured
from the last lifecycle update on a monotonic clock (immune to NTP steps). A
background reaper sweeps on an interval sized to the TTL (clamped to 1-300s): it
refreshes parent state, evicts expired terminal jobs, and prunes bookkeeping.
Eviction is child-protected - a parent is reaped only after its children - so
polling a parent never races cleanup. Ephemeral apply paths
(`ApplyFirmwareObject`, `ApplySwitchSystemImage`) additionally register a cleanup
plan that deletes their temporary artifact cache once all children reach a
terminal state. If shutdown rejects starting an already-created worker, its
cleanup plan still runs under the tracked supervisor. Cleanup is best effort
and remains subject to shutdown drain deadlines.
