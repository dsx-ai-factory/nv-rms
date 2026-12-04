# LP30 Hardware Support Notes

This document records the LP30 implementation decisions and the repeatable
workflow used to add the platform to Rack Management Service (RMS). LP30
support is under development.

For the general checklist, see
[Adding Support for New RMS Hardware](new-hardware-support.md).

## Identity Contract

LP30 is descriptor-only on the gRPC wire. It does not add a protobuf
`NodeType` enum value. Callers send `NODE_TYPE_UNSPECIFIED` and this descriptor:

| Attribute | Canonical value |
| --- | --- |
| `role` | `compute` |
| `vendor` | `nvidia` |
| `product_family` | `lp30` |

RMS resolves the descriptor to the internal node type
`compute_lp30_nvidia`. The accepted input alias `lpx30` is normalized to
`lp30` when RMS resolves the request. LP30 racks use rack type `NVL_LP30` and model
`LP30`.

The test-client node CSV layout for a descriptor-only LP30 tray is:

```text
node_id,rack_id,bmc_ip,bmc_port,bmc_user,bmc_password,bmc_mac,compute_lp30_nvidia
```

The client converts the stable RMS type name to the canonical descriptor.
Legacy rows with an explicit protobuf enum retain their existing layout.

## Management Interfaces

LP30 compute support uses only the BMC Redfish endpoint. RMS does not require
the host operating-system endpoint for inventory, power, topology, or
out-of-band firmware operations.

LP30 does not enable host-side NIC/LinkX updates or the GB200-specific recovery
flow. If `ExecuteColdReboot` includes an LP30 tray, RMS rejects the entire
request before reserving any node or changing rack power. Per-node power RPCs
and firmware activation remain available for LP30.

Use authenticated collection requests to validate credentials. The service
root may be public and is not sufficient proof that credentials work.

Do not issue reset, power, activation, or firmware-update actions during
discovery.

## RMS Implementation Map

LP30 follows the thin-wrapper pattern:

- `src/domain/node.rs` owns the internal node type, product family, and
  NVFWUPD profile.
- `src/api/grpc/node_type_resolver.rs` translates the descriptor to the
  internal type and returns the canonical descriptor.
- `src/api/grpc/conversions.rs` maps the internal LP30 type back to
  `NODE_TYPE_UNSPECIFIED` so protobuf compatibility is preserved.
- `src/nodes/compute_lp30_nvidia.rs` delegates standard Redfish power and
  topology behavior to the NVIDIA GB compute implementation.
- `src/nodes/instance.rs` provides exhaustive runtime dispatch.
- `src/racks/nvl_gb.rs` and `src/orchestrator/rack_manager.rs` provide the
  distinct `NVL_LP30` rack family.
- `src/nodes/nvfwupd_adapter.rs` selects the LP30 NVFWUPD server profile.
- `src/api/grpc/firmware_handlers.rs` uses the standard full compute-tray
  activation and post-activation version check.
- `src/api/grpc/firmware_object_handlers.rs` maps LP30 HMC and BMC packages to
  Redfish targets.
- `tests/client/src/main.rs` constructs a descriptor from the stable RMS type
  name in the CSV type column.

Paths in this section are relative to `crates/rackmanagementservice`.

When no external LP30 profile is enabled, RMS uses its embedded
`hardware-profiles/v1/compute_lp30_nvidia.yaml`. That profile flashes HMC before
BMC and, when activation is requested, activates the tray once after both.
Disabling an override does not disable firmware updates.

An enabled override can declare [per-target activation requirements](../../hardware-profiles/README.md#target-activation-requirements)
for the HMC and BMC bundles. Scoped BMC and host resets use the shared compute
activation workflow.

## NVFWUPD Integration

RMS selects `ServerType::LP30` and reuses the NVFWUPD implementation; it does
not carry a separate NVFWUPD port or a fork of the GB-family target.

The required behavior is:

1. Select `ServerType::LP30` through the RMS adapter and use the existing
   GB-family Redfish target.
1. Match packages to their intended Redfish firmware inventory entries.
1. Preserve component context when PLDM metadata describes multiple images.
1. Use the chassis `SKU` where needed to identify inventory entries.
1. Allow LP30 `.fwpkg` updates and the standard full compute activation flow.

The upstream target handles package identity and inventory matching. Keep
transport timing and Redfish paths in the shared workflow context so configured
hardware profiles are honored. Do not add an LP30-only target or change GB200,
GB300, or VR NVL72 behavior while integrating RMS.

Paths in this section are relative to `crates/rust_nvfwupd`.

## Firmware Catalog Handling

Only catalogs whose `ProductName` is `LP30` or `LPX30` (case-insensitive)
can supply firmware for LP30 nodes, and those catalogs cannot supply firmware
for other node types. Within the catalog, RMS selects the `Compute Tray` board
by type, not by board name, board ID, or SKU.

LPX30 HMC and BMC components can contain several locations with an empty
artifact-kind `Type`, including certificates, public keys, raw images, and
the signed update package. For LP30/LPX30, RMS infers a firmware payload only
when the HMC or BMC location basename ends in `.fwpkg`. This is separate from
the component-level channel `Type`, which defaults to `Prod` when omitted for
these management components. Explicit channels and artifact kinds are preserved;
recovery packages are never included in the ordinary flash plan.

The default profile sends `HMC` to its configured chassis target. For `BMC`,
the driver derives the target from the package.

Before flashing, use `CompareFirmwareObject` to compare catalog versions with
the tray's Redfish inventory, or `CompareFirmwareObjectByPLDM` to compare
versions embedded in the selected packages. Both read inventory through the BMC;
no host OS access is required.
For example, `vHMC` in the BMC bundle maps to `HGX_FW_BMC_0`, not `FW_BMC_0`.
Neither RPC uploads firmware, activates it, or changes power.

The sample firmware manifest is
`sample_firmware_manifest/LPX30_0.3_build1_sanitized.json`. Never commit an unsanitized
release catalog, credentials, internal download URLs, personal information, or
lab identifiers. Use `example.invalid` URLs and representative package names.

## Validation Sequence

Run automated checks before using hardware:

1. Unit-test descriptor resolution and protobuf normalization.
1. Unit-test rack admission and node construction.
1. Unit-test LP30 NVFWUPD package matching, including negative tests proving
   the normal GB profile is unchanged.
1. Unit-test SOT parsing so certificate and raw-image locations are ignored.
1. Build the test client with the `grpc-client` feature.
1. Run the gRPC batch power-read test with a descriptor-only LP30 node.
1. Run the repository build, lint, documentation, and full test gates from
   `AGENTS.md`.
