# Utility

Service-wide RPCs. `GetJobStatus` is the generic poller for the async jobs
described in [the async job model](overview.md#the-async-job-model).

| RPC | Sync/Async | Behavior | Key inputs | Key outputs |
| --- | --- | --- | --- | --- |
| `GetVersion` | Sync | Return the server version string. | - | `version` |
| `ListActiveJobs` | Sync | List queued and running workflow jobs. | Optional rack, node, workflow type, and pagination | `jobs[]`, `next_page_token` |
| `ListJobHistory` | Sync | List retained completed and failed jobs, one row per job. | Optional rack, node, workflow type, and pagination | `jobs[]`, `next_page_token` |
| `GetJobStatus` | Sync | Generic job-status poller. Returns the requested job; set `include_child_job_states` to include child jobs that RMS still tracks. Polls any tracked job, including `UpdateSwitchSystemPassword` and `BatchResetSwitchSdnFactoryDefault` jobs. | `job_id`, `include_child_job_states` | `job_states[]` |

Child jobs that are no longer tracked are omitted without failing the request.
To check whether the child list is complete, compare the returned child job IDs
with the parent's `child_job_ids`.

## Recover a lost job ID

If a client restarts before it receives an `ApplyStoredFirmwareObject` response:

1. Call `ListActiveJobs` with the known rack or node ID and set `workflow_type`
   to `WORKFLOW_TYPE_FIRMWARE_UPDATE`. Use the creation time to identify the
   matching request.
1. If the job already finished, call `ListJobHistory` with the same filters.
1. Poll the matching `job_id` with `GetJobStatus`. To see the whole batch, set
   `include_child_job_states` to `true`. If the match is a child, use its
   `parent_job_id`. If the match is the batch parent, use its own `job_id`.

Filters match each job's own IDs exactly. A node-only query searches across
racks and returns the node's jobs, not their siblings. A rack-only query can
also return batch parents. Omit `workflow_type` or use
`WORKFLOW_TYPE_UNSPECIFIED` to include all workflow types.

Results are newest-created first. Follow `next_page_token` with the same RPC
and filters to read another page. A page size of zero uses the default of 100.
Values above 500 return up to 500 jobs per page. A job may move from active to
history between requests.

Both lists are local to the running RMS instance. History uses the existing
`workflows.terminal_job_ttl_seconds` retention setting (default 24 hours);
it is not the persistent successful-apply history from `GetFirmwareObjectHistory`.
An empty list after eviction or an RMS restart does not prove the request
was never accepted. Do not automatically resubmit a firmware update on that basis.
