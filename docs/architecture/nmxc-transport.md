# NMX-C transport

The `Nmxc` client supports controller observations and complete static
configuration file writes. These operations use NMX-C's protocol definitions
within RMS rather than the northbound RMS API.

## Protocol source

RMS vendors the NMX-C protocol, released by NVIDIA under Apache-2.0, in
`crates/rackmanagementservice/src/api/grpc/proto/nmx_c.proto`.

The vendored file preserves the upstream header, uses LF line endings, and
removes trailing whitespace.
RMS adds `optional` to `SwitchTopoInfo.deviceUid`, `GpuTopoInfo.deviceUid`,
and `PortTopoInfo.portNum`, `peerPortDeviceUid`, and `peerPortNum`. These
annotations retain the upstream field numbers and wire types while preserving
RMS's distinction between omitted identifiers and explicitly encoded zero.
Keep these 5 annotations when updating the vendored file.

The build generates the NMX-C messages, client methods, and server handlers.
RMS calls the generated client methods and applies a deadline covering both
client readiness and the RPC. Hello sends the current version from the vendored
schema, 2.60. If the controller returns `NMX_ST_VERSION_MISMATCH` (7), RMS
reports the version it sent and fails the handshake. When opening a fabric
controller connection, RMS logs the switch target and sent version for a version
mismatch. Startup retries for that connection handle only gRPC `Unavailable`.
A Hello version mismatch also stops topology recovery after a controller
restart and V2 reconciliation on an already-enabled primary.

## Observations

The transport can read controller state, topology, switch nodes, and compute
nodes. Every response requires a server header with a successful NMX-C return
code. A successful gRPC exchange alone does not establish operation success.

The wire models preserve physical identities, device and node health, port
states, and unknown enum values. The transport does not aggregate health or
compare observations against a requested fabric configuration.

Clients that do not implement an observation operation return `Unimplemented`.

## Static configuration files

`set_static_config_file` sends the complete caller-supplied file content through
`SetStaticConfig`, including empty content. The transport preserves comments,
line endings, and text without interpreting or merging configuration keys.

The caller owns file content and any readback or controller restart required by
the workflow. Clients without file-content support return `Unimplemented`.

Static configuration requests and responses use the protocol's key/value or
file-content `oneof`. Key lookup reads `StaticConfigResponse.staticConfig`;
the protocol does not define a top-level key/value response field.

## Static configuration keys

The existing key/value write operation remains available, but it accepts only a
`managed_config::StaticConfigEntry`. Constructing one validates the file name,
the key, and the literal value, so callers cannot reach the transport with a
value that would add a directive or comment to a controller file, or with a file
name that is not a bare basename. The transport itself performs no validation;
the type is what carries the guarantee to every call site.

The `fm_config` topology key is reserved. `StaticConfigEntry::new` rejects it in
any letter case, and only `StaticConfigEntry::topology` can write it.
