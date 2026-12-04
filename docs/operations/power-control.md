# Power Control

See [Operations Overview](overview.md) for the conventions (in-band failures,
registered vs. ephemeral targets) referenced below.

All power RPCs are synchronous except `ExecuteColdReboot`, which returns a job ID.
Use a one-element node set to read or change the power state of a single device.
Each request supplies its node endpoints and credentials; registration is not
required.

| RPC | Sync/Async | Behavior | Key inputs | Key outputs |
| --- | --- | --- | --- | --- |
| `BatchSetPowerState` | Sync | Apply one operation to a caller-supplied **ephemeral** node set, independently per node. | `operation`, `nodes` (with per-node endpoints + creds) | `NodeBatchResponse` (`node_results[]`, `stats`) |
| `BatchGetPowerState` | Sync | Read power state for a caller-supplied **ephemeral** node set. | `nodes` | `NodeBatchResponse` + `node_power_states[]` |
| `ExecuteColdReboot` | Async via `GetJobStatus` | Run the full rack cold reboot sequence on caller-supplied **ephemeral** nodes as one coordinator job. | `nodes` (compute, switch, and power shelf devices of one rack), `domain?`, optional timeouts | `response.job_id` |

Invalid `operation` enums are rejected with `INVALID_ARGUMENT`. A batch's overall
status is `Success` only when zero nodes failed. Batch switch power operations
require a BMC endpoint (Redfish) and BMC credentials.

## Tray auxiliary power cycle

Use `POWER_OPERATION_AUX_POWER_CYCLE` (9) with `BatchSetPowerState` to cycle a
compute or switch tray's auxiliary power through its BMC. This can restart both
the BMC and the host. It is not a BMC software restart or an ordinary host reset.
`POWER_OPERATION_RESET` (3) is unchanged.

The batch power RPC routes operation 9 explicitly to the BMC. The compute node
implementation rejects auxiliary cycles addressed to `System` or `HMC`; other
power operations retain their existing target routing.

The operation requires BMC connectivity and credentials. RMS discovers the
`#NvidiaChassis.AuxPowerReset` action in the BMC's chassis collection and sends
`{"ResetType":"AuxPowerCycle"}`. A compute hardware profile can instead provide
an authoritative `driver.redfish.power.aux_power_cycle_path` action path.
Hardware without this action or override is unsupported; RMS does not guess a
path or fall back to a host reset or NVUE. Multiple distinct advertised targets
are rejected as ambiguous. Power shelves do not support this operation.

Success means the BMC accepted the action, not that the tray has finished
restarting. RMS does not wait for readiness or retry the reset. A connection
failure after sending it can mean the BMC reset before responding; check tray
health before deciding whether to retry. Device failures follow the existing
batch power API contract: each failed node returns `FAILURE` and includes the
reason in its `error_message`.

Supply a `nodes` set containing each tray's platform and BMC endpoint. The
bundled client accepts `batch_set_power_state <nodes.csv> 9`.

Use this disruptive operation only during maintenance, with firmware updates
and other operations on the trays stopped. Like other batch power calls, the
standalone path does not acquire registered-rack power guards.

## Power shelf graceful power off

Some power shelves have no graceful power off in hardware. RMS hides this from
callers: `POWER_OPERATION_OFF` and `POWER_OPERATION_GRACEFUL_SHUTDOWN` work on
every power shelf type, except a LiteOn shelf that advertises no usable power
off action and a Delta VR NVL72 shelf whose `ResetActionInfo` excludes
`ForceOff` (refer to the failure cases below). The generated
[API reference](../api-reference/index.md) describes
`POWER_OPERATION_GRACEFUL_SHUTDOWN` as the Redfish `ResetType`
`GracefulShutdown`, because it comes from the `librms` protobuf definitions. For
power shelves, the behavior on this page applies.

- **LiteOn:** RMS uses `#Chassis.Off` if the chassis advertises it. Otherwise it
  uses `#Chassis.Reset` with `ResetType` `GracefulShutdown`, unless the action's
  `ResetActionInfo` lists allowable values that exclude it. If the shelf offers
  neither, RMS serves the request as `#Chassis.ForceOff`, or `#Chassis.Reset`
  with `ResetType` `ForceOff` when no direct `ForceOff` action exists.
- **Delta GB200 and GB300:** the shelf only has a `TurnOffPSUs` action, so RMS
  serves both operations with it.
- **Delta VR NVL72:** the shelf has no graceful power off, so RMS serves both
  operations as `#Chassis.Reset` with `ResetType` `ForceOff` on the shelf
  chassis. Power on uses `ResetType` `On`. If the action's `ResetActionInfo`
  lists allowable values that exclude the reset type, RMS sends nothing and the
  request fails.

RMS applies the fallback only when the shelf advertises no graceful path. If an
advertised graceful action fails, RMS returns the error and does not retry it as
a hard power cut. When a request falls back, RMS logs a warning with the node
ID, the requested operation, and the action it used. RMS logs that warning
before it sends the action, so the log exists even if the shelf rejects it.
`POWER_OPERATION_FORCE_OFF` always uses the force path directly.

If a LiteOn shelf advertises no usable power off action at all, or a Delta VR
NVL72 shelf's `ResetActionInfo` lists allowable values that exclude `ForceOff`,
RMS sends nothing and the request fails. Failures are in-band, so clients never
receive a gRPC error code for these cases:

- `BatchSetPowerState` reports `FAILURE` for the node. For LiteOn, the per-node
  `error_message` lists the chassis actions the shelf advertises. For Delta VR
  NVL72, it names the refused `ResetType` and the advertised allowable values.
- `ExecuteColdReboot` fails the job, and the failure text includes that same
  message.

Power shelves still reject `POWER_OPERATION_RESET`, `POWER_OPERATION_AUX_POWER_CYCLE`,
`POWER_OPERATION_GRACEFUL_RESTART`, and `POWER_OPERATION_FORCE_RESTART`.

## Cold reboot

`ExecuteColdReboot` orchestrates a full rack cold reboot on caller-supplied
nodes, with no inventory registration. The request must contain devices from a
single rack, including at least one power shelf, one compute tray, and one
switch tray. RMS rejects a request that fails this check before any power
action. Switch nodes need both a BMC endpoint and a host endpoint.

Specify each device's platform in `NodeInfo` with `type` or `node_descriptor`.
A valid `type` other than `NODE_TYPE_UNSPECIFIED` takes precedence over
`node_descriptor`. For platforms without an enum value, provide
`node_descriptor` and omit `type` or set it to `NODE_TYPE_UNSPECIFIED`.

RMS reports invalid selectors as per-node failures and rejects the entire
request before reserving any node or starting any power operation.

The sequence gracefully shuts down the compute trays, powers off the power
shelves, waits for the capacitors to discharge, powers the shelves back on,
waits for the tray BMCs and the switch NVOS to come up, and then powers on the
compute nodes. The sequence is fail-fast with no automated rollback.

The RPC returns a coordinator job ID immediately. Poll it with `GetJobStatus`:
while the job runs, `state_description` reports the current runbook step. On
completion or failure, `result_json` holds the per-stage timeline. The optional
timeout fields override the per-stage wait floors, poll maximums, and poll
interval, and each unset field falls back to the server default. For the request
fields and defaults, refer to
[`ExecuteColdReboot`](../api-reference/generated/power-control.md#executecoldreboot).
