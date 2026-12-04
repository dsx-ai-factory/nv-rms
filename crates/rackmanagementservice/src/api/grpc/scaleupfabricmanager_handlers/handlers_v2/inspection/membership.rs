/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Matches devices in live topology to caller node IDs by chassis and tray.

use std::collections::BTreeSet;

use super::{FabricEvidence, ObservedIdentity, record_read_error};
use crate::libnmxc::nmxc_model as nmx;

/// Retains a topology entry and the caller identity matched during discovery.
pub(super) struct MatchedDevice<'a> {
    /// Source device, including entries whose kind or physical identity is unknown.
    pub(super) device: &'a nmx::DeviceTopoInfo,

    /// Unique caller identity, or none when matching failed or was not requested.
    pub(super) node: Option<&'a ObservedIdentity>,
}

/// Uses devices in GetTopologyInfo to identify members, not entries in the node lists.
/// Multiple GPUs in one compute tray produce one node ID. Missing or ambiguous
/// requested identities add errors. Every topology entry is retained for projection.
pub(super) fn resolve_members<'a>(
    observed: &mut FabricEvidence,
    topology: &'a nmx::FmTopologyInfo,
    switches: &[&'a ObservedIdentity],
    computes: &[&'a ObservedIdentity],
    compute_inventory_supplied: bool,
) -> Vec<MatchedDevice<'a>> {
    use nmx::device_topo_info::Device;

    let mut switch_ids = BTreeSet::new();
    let mut compute_ids = BTreeSet::new();

    let matched = topology
        .device_topo_info
        .iter()
        .map(|device| {
            let node = match device.device.as_ref() {
                Some(Device::SwitchTopoInfo(source)) => {
                    let node = match_node(observed, source.loc.as_ref(), switches);

                    if let Some(node) = node {
                        switch_ids.insert(node.node_id.clone());
                    }

                    node
                }
                Some(Device::GpuTopoInfo(source)) if compute_inventory_supplied => {
                    let node = match_node(observed, source.loc.as_ref(), computes);

                    if let Some(node) = node {
                        compute_ids.insert(node.node_id.clone());
                    }

                    node
                }
                Some(Device::GpuTopoInfo(_)) => None,
                None => {
                    membership_error(observed, "live topology contains an unidentified device");

                    None
                }
            };

            MatchedDevice { device, node }
        })
        .collect();

    if !switch_ids.contains(&observed.observation.primary_switch_node_id) {
        membership_error(
            observed,
            "controller switch is absent from resolved live topology",
        );
    }

    observed.observation.switch_node_ids = switch_ids.into_iter().collect();
    observed.observation.compute_node_ids = compute_ids.into_iter().collect();

    matched
}

/// Matches physical identity once; an omitted compute inventory bypasses this check.
fn match_node<'a>(
    observed: &mut FabricEvidence,
    location: Option<&nmx::LocationInfo>,
    inventory: &[&'a ObservedIdentity],
) -> Option<&'a ObservedIdentity> {
    let Some(location) = location.filter(|location| {
        !location.chassis_serial_number.trim().is_empty() && location.tray_index != u64::MAX
    }) else {
        membership_error(observed, "live device has no usable physical identity");

        return None;
    };

    let mut matches = inventory.iter().copied().filter(|node| {
        node.chassis_serial_number == location.chassis_serial_number
            && u64::from(node.tray_index) == location.tray_index
    });

    match (matches.next(), matches.next()) {
        (Some(node), None) => Some(node),
        _ => {
            membership_error(
                observed,
                "live device physical identity does not resolve to exactly one inventory node",
            );

            None
        }
    }
}

/// Records a matching error without marking the topology read as failed.
fn membership_error(observed: &mut FabricEvidence, message: &str) {
    record_read_error(&mut observed.reads, "topology", message);
}
