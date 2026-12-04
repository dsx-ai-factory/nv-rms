# Inventory and Device Info

`BatchGetNodeDeviceInfo` retrieves tray and chassis location metadata for a
caller-supplied node set. It is synchronous and does not require node or rack
registration.

Each `NodeInfo` supplies `node_id`, `rack_id`, a hardware type or descriptor,
and the management endpoints and credentials needed to query that device.
Compute nodes use their BMC endpoint for Redfish reads. Switches use their host
endpoint for NVUE reads; a BMC endpoint is optional for this operation. RMS
constructs temporary node objects without adding them to its inventory.

The response contains `status`, `message`, `node_device_details[]`, and
aggregate `stats`. Successful device details include the node ID and available
chassis serial number, slot number, and tray index. Results retain request
order. A failed node makes the overall status `Failure`, while successful
results remain available. An empty node set returns `Failure`.

Power shelves expose no device information. They count as successful queries
and return no device details, without requiring endpoints or credentials.

Dell GB200 AMI nodes use `role=compute`, `vendor=dell`, and
`product_family=gb200` in `node_descriptor`. The host BMC firmware inventory
entry is `BMC`; `HGX_FW_BMC_0` identifies the separate HMC.

## Client node CSV

Build the bundled client with
`cargo build --release -p rackmanagementservice --features grpc-client --bin rack_manager_client`.
Its node-list CSV accepts a protobuf enum number/name or an RMS stable node name
in the `type` column. Stable names such as `compute_gb200_dell` use the canonical
server mappings to supply the descriptor when no protobuf enum value exists.
This applies to direct node-list operations, including firmware inventory,
comparison, and firmware-object apply. Numeric type-keyed target and
component-filter arguments retain their existing protobuf enum format.

```csv
# node_id,rack_id,ip,port,username,password,mac,type,endpoint_role
dell-gb200-01,dell-lab,192.0.2.4,443,BMC_USER,BMC_PASSWORD,02:00:00:00:00:04,compute_gb200_dell,bmc
```

Use a comment beginning with `#` for the optional header. Supply the actual BMC
address, MAC, and credentials in an uncommitted local CSV.

See [Operations Overview](overview.md) for shared response conventions and
[Firmware](firmware.md) for installed-firmware inventory queries.
