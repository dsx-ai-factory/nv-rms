# RMS Hardware Compatibility List

This Hardware Compatibility List (HCL) is provided for reference purposes only.
Systems listed here have been unit tested or exercised internally in limited
RMS scenarios. Inclusion in this list does not imply qualification,
certification, or support, and does not represent a commitment to ongoing
compatibility. For specific hardware support inquiries or technical
specifications, please contact the original hardware vendor.

RMS compatibility depends on both the hardware management interface and the node
identity sent by the caller. New clients should send `node_descriptor` attributes
using the matrix below. Legacy `NodeType` values remain supported; when a request
sets a non-`NODE_TYPE_UNSPECIFIED` `NodeType`, that enum value overrides
`node_descriptor` for dispatch.

Last Updated: 2026-11-24

The Platform, Node Type, and Vendor columns list the `product_family`, `role`,
and `vendor` node descriptor attributes that identify each entry. See
[Node Descriptor Translation](#node-descriptor-translation) for how RMS
resolves these attributes.

## NVIDIA-Validated Hardware

Hardware in this section has been tested by NVIDIA engineers against the listed
management interfaces.

| Platform | Node Type | Vendor | Management Interface | Notes |
| --- | --- | --- | --- | --- |
| `gb200` | `compute` | `nvidia` | Redfish over HTTPS | NVIDIA GB200 1RU compute tray path for inventory, power, and firmware workflows. |
| `gb200` | `compute` | `wiwynn` | Redfish over HTTPS | Wiwynn GB200 reuses the reference compute path and accepts all eligible HMC and BMC firmware locations supplied by the firmware manifest. |
| `gb200` | `compute` | `dell` | Redfish over HTTPS | Dell GB200 compute with an AMI host BMC. Supports BMC `.ima`, HMC nosbios `.fwpkg`, and SBIOS `.fwpkg` updates with two activation stages. |
| `gb200` | `switch` | `nvidia` | NVUE REST and SSH | NVIDIA GB200 NVSwitch tray path for switch inventory and firmware workflows. |
| `gb200` | `power_shelf` | `liteon` | Redfish over HTTPS | LiteOn GB200 power shelf path for inventory, power, and firmware workflows. |
| `gb200` | `power_shelf` | `delta` | Redfish over HTTPS | Delta GB200 power shelf path for inventory, power, and firmware workflows. |
| `gb300` | `compute` | `nvidia` | Redfish over HTTPS | NVIDIA GB300 compute tray path for inventory, power, and firmware workflows. |
| `gb300` | `compute` | `lenovo` | Redfish over HTTPS | Lenovo GB300 compute tray path for inventory, power, and firmware workflows. |
| `gb300` | `compute` | `supermicro` | Redfish over HTTPS | Supermicro GB300 uses the manifest-selected nosbios, BIOS, and host-BMC payloads with required power cycles between nosbios and BIOS. |
| `gb300` | `switch` | `nvidia` | NVUE REST and SSH | NVIDIA GB300 NVSwitch tray path for switch inventory and firmware workflows. |
| `gb300` | `power_shelf` | `liteon` | Redfish over HTTPS | LiteOn GB300 power shelf path for inventory, power, and firmware workflows. |
| `gb300` | `power_shelf` | `delta` | Redfish over HTTPS | Delta GB300 power shelf path for inventory, power, and firmware workflows. |
| `vrnvl72` | `compute` | `nvidia` | Redfish over HTTPS | NVIDIA VR NVL72 compute tray path for inventory, power, and firmware workflows. |
| `vrnvl72` | `switch` | `nvidia` | BMC Redfish over HTTPS, NVUE REST, and SSH | NVIDIA VR NVL72 NVSwitch tray. BMC Redfish handles power, firmware inventory, comparison, and activation; firmware uploads use NVUE and SSH. Update requests require both BMC and host credentials. |
| `vrnvl72` | `power_shelf` | `liteon` | Redfish over HTTPS | LiteOn PF-1114-1RD. Covers inventory, power, PMC firmware updates, and all-PSU firmware updates through `UpdateService.HttpPushUri`. This shelf exposes standard DMTF `PowerSubsystem/PowerSupplies` resources and OEM inventory at `/redfish/v1/Chassis/powershelf/Power/Oem/LiteOn/PowerUnits`, although Redfish discovery omits the OEM links. Direct OEM per-PSU updates do not take effect; explicit per-slot requests and automatic OEM fallback are disabled for this model. The chassis exposes no `#Chassis.Off`, and its `ResetActionInfo` allows only a `ResetType` of `Reset`, so RMS serves graceful power off requests with `#Chassis.ForceOff`. |
| `vrnvl72` | `power_shelf` | `delta` | Redfish over HTTPS | RMS reuses the Delta GB200/GB300 Redfish behavior for power state and NVFWUPD firmware workflows (`DeltaPMC` and `DeltaPSU` components). Power control uses `#Chassis.Reset` (`On` / `ForceOff`) on the shelf chassis, as reported by AHE54V2037A shelves on an NVIDIA PMC. |

## Community-Validated Hardware

Hardware in this section has been validated by community contributors. NVIDIA
has not independently tested these platforms. Entries require a linked PR with
evidence of the commands and lifecycle paths tested.

| Platform | Node Type | Vendor | Management Interface | Contributor | Notes |
| --- | --- | --- | --- | --- | --- |

## Hardware Under Development

This list outlines platforms that are under development and have not undergone
full RMS compatibility testing.

| Platform | Node Type | Vendor | Management Interface | Notes |
| --- | --- | --- | --- | --- |
| `lp30` | `compute` | `nvidia` | Redfish over HTTPS | LP30 uses the BMC for inventory, power, topology, and out-of-band firmware workflows. |

## Node Descriptor Translation

VR NVL72 switches use BMC Redfish for power, firmware inventory, comparison, and
firmware activation. Firmware uploads still use NVUE/SSH; update requests require
both BMC and host credentials. This does not change GB200/GB300 switch routing.

RMS resolves a descriptor to the internal node type at the gRPC boundary. The
required identity keys are `role`, `vendor`, and `product_family`. The optional
`inventory_profile` key selects a deployment-defined expected firmware
inventory, including optional physical Flint device counts, and does not affect
node-type resolution. RMS rejects descriptors
with missing or empty required attributes and rejects unsupported attributes.

`inventory_profile` is an opaque, case-sensitive identifier after trimming.
RMS looks it up in `[workflows.expected_inventory_profiles]`. Missing metadata
preserves legacy firmware behavior; an empty or unknown supplied profile
rejects that node before firmware work starts.

Dell GB200, Wiwynn GB200, Supermicro GB300, NVIDIA LP30, and the VR NVL72 LiteOn
and Delta power shelves are descriptor-only and do not add `NodeType` protobuf
enum values. Requests use `NODE_TYPE_UNSPECIFIED` with the descriptors shown below.

| `role` | `vendor` | `product_family` | Internal node type |
| --- | --- | --- | --- |
| `compute` | `nvidia` | `gb200` | `compute_gb200_nvidia` |
| `compute` | `wiwynn` | `gb200` | `compute_gb200_wiwynn` |
| `compute` | `dell` | `gb200` | `compute_gb200_dell` |
| `compute` | `nvidia` | `gb300` | `compute_gb300_nvidia` |
| `compute` | `lenovo` | `gb300` | `compute_gb300_lenovo` |
| `compute` | `supermicro` | `gb300` | `compute_gb300_supermicro` |
| `compute` | `nvidia` | `vrnvl72` | `compute_vrnvl72_nvidia` |
| `compute` | `nvidia` | `lp30` or `lpx30` | `compute_lp30_nvidia` |
| `switch` | `nvidia` | `gb200` | `switch_gb200_nvidia` |
| `switch` | `nvidia` | `gb300` | `switch_gb300_nvidia` |
| `switch` | `nvidia` | `vrnvl72` | `switch_vrnvl72_nvidia` |
| `power_shelf` | `liteon` | `gb200` | `powershelf_gb200_liteon` |
| `power_shelf` | `delta` | `gb200` | `powershelf_gb200_delta` |
| `power_shelf` | `liteon` | `gb300` | `powershelf_gb300_liteon` |
| `power_shelf` | `delta` | `gb300` | `powershelf_gb300_delta` |
| `power_shelf` | `liteon` | `vrnvl72` | `powershelf_vrnvl72_liteon` |
| `power_shelf` | `delta` | `vrnvl72` | `powershelf_vrnvl72_delta` |
