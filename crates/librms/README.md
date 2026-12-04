# Rack Management Service Rust crate

This crate provides shared RMS protobuf wire types plus optional generated client
and server support for the NVIDIA Rack Management Service (RMS).

## Overview

The NVIDIA Rack Management Service provides functionality for managing NVIDIA
multi-node NVLINK rack-scale hardware.

## Device information

Use `BatchGetNodeDeviceInfo` to query device location metadata for caller-supplied
nodes. Each request supplies the hardware identity, endpoints, and credentials;
RMS does not register the supplied nodes. Registered-inventory RPCs
(`CreateNodes`, `UpdateNode`, `DeleteNode`, `ListRacks`, `ListNodeInventory`,
`GetNodeDeviceInfo`, and `ListNodeDeviceInfoByNodeType`) are no longer exposed.

## Power and firmware RPC migration

Use the following batch APIs for power control, firmware inventory, and node
firmware updates with caller-supplied nodes, including a single target:

| Removed RPC | Replacement |
| --- | --- |
| `SetPowerState` | `BatchSetPowerState` |
| `GetPowerState` | `BatchGetPowerState` |
| `GetNodeFirmwareInventory` | `BatchGetFirmwareInventory` |
| `GetRackFirmwareInventory` | `BatchGetFirmwareInventory` |
| `UpdateFirmware` | `BatchUpdateFirmware` |
| `BatchUpdateFirmwareByNodeType` | `BatchUpdateFirmware` |

Supply each node's identity, endpoints, and credentials in `NodeInfo`. For rack
inventory queries or updates by node type, the caller supplies the complete
selected node list. Firmware updates also need targets keyed by node type or
hardware descriptor. Existing request and response message types remain
available; the removed RPCs are absent from the service and `RmsApi` trait.

## Firmware job polling

Poll firmware update and firmware-object apply jobs with `GetJobStatus` through
the generated client or `RmsApi::get_job_status`. The `GetFirmwareJobStatus` RPC,
its request and response types, and `FirmwareJobState` have been removed.

Read the requested job from `GetJobStatusResponse.job_states`. Its
`execution_state` uses `JobExecutionState`, and its `error_code` uses `JobError`.
Set `include_child_job_states` to `true` to also return a parent job's children
that RMS still tracks. The parent is first in the list.
Child jobs that are no longer tracked are omitted without failing the request.
To check whether the child list is complete, compare the returned child job IDs
with the parent's `child_job_ids`.

An unknown job ID returns gRPC `NOT_FOUND`.
The test client exposes this API as `job_status <job_id>`.

If the apply response was lost, call `ListActiveJobs` with the rack ID, node ID,
or both. Set `workflow_type` to `WORKFLOW_TYPE_FIRMWARE_UPDATE` to narrow the
results to firmware updates. If the job already finished, check `ListJobHistory`
with the same filters. Pass the matching ID to `GetJobStatus`. For the whole
batch, set `include_child_job_states` to `true` and use the child's
`parent_job_id` or the batch parent's own `job_id`. History is retained in
memory on the RMS instance until eviction or restart.

## Features

- `client`: generated client APIs plus the TLS, retry, and transport stack.
- `server`: generated `rack_manager_server` service definitions.
- `serde`: serde derives for generated protobuf models.

The default feature set is `client` and `serde` to preserve existing client
consumer behavior. Consumers that only need shared types or server definitions
can use `default-features = false` and enable the smaller feature set they need.

## Testing

Run the feature matrix before publishing changes that touch generated protobuf,
client, server, or serde support:

```bash
cargo test -p librms --no-default-features
cargo test -p librms --no-default-features --features client
cargo test -p librms --no-default-features --features server
cargo test -p librms --all-features
```

## License

This project is licensed under the Apache 2.0 License - see the LICENSE file for
details.

## Caller-owned observability

Transport layers are trusted, caller-supplied code that sits above TLS and sees plaintext
requests and responses. Production deployments are expected to use mTLS.

`RmsClientConfig::transport_layer` accepts an optional `Arc<dyn RmsTransportLayer>`.
Its `layer` method wraps the cloneable HTTP transport before the V1 or V2 tonic client
is constructed. The layer is applied again on connection rebuilds and covers readiness
probes as well as application RPCs. TLS, timeout, pooling, and retry policy remain owned
by librms. With `None` (the default), transport behavior is unchanged.

`RmsClientConfig::rpc_observer` accepts an optional `Arc<dyn RpcObserver>` for decoded
unary calls through generated API wrappers and `RackManagerApi`, including its V2 method.
Observers receive protobuf method/type names, encoded message bodies, client-side UTC
call boundary times as `SystemTime`, and the final tonic status code. Call start precedes
lazy connection setup and readiness retries. Readiness probes do not create separate
observations. The observer's span is entered while polling the call, so a transport layer
can propagate that span's context. No encoding or observer callback occurs with `None` or
when `RpcObserver::enabled` returns false.

Observers receive unredacted payloads; redaction is the observer's responsibility, and
observers must not block. librms does not log the payloads itself. `RpcObserver::start` and
`RpcObservation::finish` return `Result`; an `Err` is logged at `warn` level and never
affects the RPC, which is then unobserved (for `start`) or simply not recorded (for
`finish`). Error status text/details and metadata are deliberately excluded from the
observer API. Implement `Drop` on the returned `RpcObservation` to record calls
cancelled before completion. `FILE_DESCRIPTOR_SET` contains the V1/V2 descriptors for
policy implementations that decode payloads dynamically. Raw tonic clients and streaming
RPCs do not use the decoded observer.
