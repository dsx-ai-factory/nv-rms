// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Comparison-only selectors. Never extend firmware apply's target contract.

use super::{FirmwareObjectComponentSelection, NodeType, profile};
use crate::config::hardware_profiles::HardwareUpdatePlan;

pub(super) struct Selector {
    pub(super) name: String,
    targets: Vec<String>,
}

impl Selector {
    pub(super) fn matches(&self, node_type: NodeType, name: &str, path: &str) -> bool {
        if self.name.is_empty() {
            return false;
        }
        if self.name.eq_ignore_ascii_case(name) || self.name.eq_ignore_ascii_case(path) {
            return true;
        }
        let server_type =
            crate::nodes::nvfwupd_adapter::to_server_type(node_type.nvfwupd_server_profile());
        self.targets.iter().any(|target| {
            nvfwupd::workflow_api::firmware_comparison_target_matches(server_type, target, path)
        })
    }
}

/// Known group names still select their packages. AP names select comparison
/// rows from all eligible packages, with exact validation against live results.
/// Unknown names take the AP path so the error can list the available APs.
pub(super) fn resolve(
    node_type: NodeType,
    selection: FirmwareObjectComponentSelection,
    hardware_profile: Option<&HardwareUpdatePlan>,
) -> (FirmwareObjectComponentSelection, Vec<Selector>) {
    let mappings = profile::mappings(node_type, hardware_profile);
    let selectors: Vec<_> = selection
        .components
        .iter()
        .map(|name| {
            let single = FirmwareObjectComponentSelection::components(vec![name.trim().to_owned()]);
            let mut targets: Vec<_> = mappings
                .iter()
                .filter(|entry| {
                    !name.trim().is_empty()
                        && entry.configured.map_or_else(
                            || single.matches_target_mapping(&entry.mapping),
                            |configured| single.matches_profile_target(configured),
                        )
                })
                .map(|entry| {
                    // The update mapping may use CPLD1 to flash the whole group.
                    // Comparison must retain the distinction from the exact CPLD1 AP.
                    if name.trim().eq_ignore_ascii_case("CPLD") {
                        "CPLD"
                    } else if entry.mapping.redfish_target.is_empty() {
                        entry.mapping.target_key
                    } else {
                        entry.mapping.redfish_target
                    }
                    .to_owned()
                })
                .collect();
            if targets.is_empty()
                && ["CX7", "CX8", "CX9", "BF3_NIC"]
                    .iter()
                    .any(|group| name.eq_ignore_ascii_case(group))
            {
                targets.push(name.to_owned());
            }
            Selector {
                name: name.trim().to_owned(),
                targets,
            }
        })
        .collect();
    // These comparison-only NIC groups are added by the planner even on
    // platforms that do not support applying them through RMS.
    let has_ap = selectors.iter().any(|selector| selector.targets.is_empty());
    let selection = if has_ap {
        FirmwareObjectComponentSelection::all()
    } else {
        selection
    };
    (selection, selectors)
}

pub(super) fn unknown_ap_error(selector: &str, names: impl Iterator<Item = String>) -> String {
    let available: std::collections::BTreeSet<_> = names.filter(|name| !name.is_empty()).collect();
    format!(
        "comparison selector {selector:?} matched no APs; available AP names: {}",
        available.into_iter().collect::<Vec<_>>().join(", ")
    )
}
