/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Projects sampled device and port evidence under matched caller nodes.

use std::collections::{BTreeMap, BTreeSet};

use super::super::observations::{
    FabricSamples, ObservedIdentity, aggregate_health, observation_identity,
    operational_link_health, reported_health,
};
use super::membership::MatchedDevice;
use crate::libnmxc::nmxc_model as nmx;
use crate::libnmxc::nmxc_model::device_topo_info::Device;

use librms::protos::rack_manager as rm;
use librms::protos::rack_manager::ScaleUpFabricReportedStatus as Status;

/// Groups matched devices once and retains every unmatched topology entry.
pub(super) fn populate_nodes(
    observed: &mut rm::ScaleUpFabricInspectionObservation,
    matched: Vec<MatchedDevice<'_>>,
    samples: &FabricSamples,
) {
    let mut groups = BTreeMap::new();

    for MatchedDevice { device, node } in matched {
        let Some(node) = node else {
            observed
                .unassociated_devices
                .push(device_observation(device));

            continue;
        };

        let (_, devices) = groups
            .entry(node.node_id.as_str())
            .or_insert_with(|| (node, Vec::new()));

        devices.push(device);
    }

    observed.nodes = groups
        .into_values()
        .map(|(node, devices)| node_observation(node, &devices, samples))
        .collect();
}

/// Combines node-list, device, and included-port evidence without changing device status.
fn node_observation(
    node: &ObservedIdentity,
    sources: &[&nmx::DeviceTopoInfo],
    samples: &FabricSamples,
) -> rm::ScaleUpFabricNodeObservation {
    let devices: Vec<_> = sources
        .iter()
        .map(|source| device_observation(source))
        .collect();

    let kind = devices.first().map(|device| device.kind());

    let identity = (
        node.chassis_serial_number.as_str(),
        u64::from(node.tray_index),
    );

    let node_indicators: Vec<_> = match kind {
        Some(rm::ScaleUpFabricDeviceKind::Switch) => samples
            .switch_nodes
            .as_ref()
            .into_iter()
            .flat_map(|nodes| &nodes.node_info_list)
            .filter(|entry| observation_identity(entry.loc.as_ref()) == Some(identity))
            .map(|entry| {
                (
                    reported_health(
                        entry.node_health,
                        nmx::SwitchNodeHealth::NmxSwitchNodeHealthUnknown,
                        nmx::SwitchNodeHealth::NmxSwitchNodeHealthHealthy,
                    ),
                    source_label(entry.node_health, nmx::SwitchNodeHealth::as_str_name),
                )
            })
            .collect(),
        Some(rm::ScaleUpFabricDeviceKind::Gpu) => samples
            .compute_nodes
            .as_ref()
            .into_iter()
            .flat_map(|nodes| &nodes.node_info_list)
            .filter(|entry| observation_identity(entry.loc.as_ref()) == Some(identity))
            .map(|entry| {
                (
                    reported_health(
                        entry.node_health,
                        nmx::ComputeNodeHealth::NmxComputeNodeHealthUnknown,
                        nmx::ComputeNodeHealth::NmxComputeNodeHealthHealthy,
                    ),
                    source_label(entry.node_health, nmx::ComputeNodeHealth::as_str_name),
                )
            })
            .collect(),
        _ => Vec::new(),
    };

    let mut statuses = vec![aggregate_health(
        node_indicators.iter().map(|(status, _)| *status),
    )];

    let mut reasons = BTreeSet::new();

    if node_indicators.is_empty() {
        reasons.insert("node health is unavailable".to_owned());
    }

    for (status, label) in node_indicators {
        if status != Status::Normal {
            reasons.insert(format!("node health: {label}"));
        }
    }

    for device in &devices {
        statuses.push(device.status());

        if !device.status_reason.is_empty() {
            reasons.insert(device.status_reason.clone());
        }

        for port in device
            .ports
            .iter()
            .filter(|port| port.included_in_link_status)
        {
            statuses.push(port.status());

            if !port.status_reason.is_empty() {
                reasons.insert(port.status_reason.clone());
            }
        }
    }

    // Unlisted ports cannot be assumed excluded, even when every listed port is normal.
    if sources.iter().any(|source| match source.device.as_ref() {
        Some(Device::SwitchTopoInfo(device)) => {
            device.num_ports > device.port_topo_info.len() as u64
        }
        Some(Device::GpuTopoInfo(device)) => device.num_ports > device.port_topo_info.len() as u64,
        None => false,
    }) {
        statuses.push(Status::Unknown);
        reasons.insert("reported port count exceeds the available observations".into());
    }

    rm::ScaleUpFabricNodeObservation {
        node_id: node.node_id.clone(),
        status: aggregate_health(statuses).into(),
        status_reason: reasons.into_iter().collect::<Vec<_>>().join("; "),
        devices,
    }
}

/// Preserves device-only health and every reported port, including excluded ports.
fn device_observation(source: &nmx::DeviceTopoInfo) -> rm::ScaleUpFabricDeviceObservation {
    let (id, kind, status, label, ports) = match source.device.as_ref() {
        Some(Device::SwitchTopoInfo(device)) => (
            device.device_uid,
            rm::ScaleUpFabricDeviceKind::Switch,
            reported_health(
                device.device_health,
                nmx::SwitchHealth::NmxSwitchHealthUnknown,
                nmx::SwitchHealth::NmxSwitchHealthHealthy,
            ),
            source_label(device.device_health, nmx::SwitchHealth::as_str_name),
            &device.port_topo_info,
        ),
        Some(Device::GpuTopoInfo(device)) => (
            device.device_uid,
            rm::ScaleUpFabricDeviceKind::Gpu,
            reported_health(
                device.device_health,
                nmx::GpuHealth::NmxGpuHealthUnknown,
                nmx::GpuHealth::NmxGpuHealthHealthy,
            ),
            source_label(device.device_health, nmx::GpuHealth::as_str_name),
            &device.port_topo_info,
        ),
        None => {
            return rm::ScaleUpFabricDeviceObservation {
                status_reason: "device data is unavailable".into(),
                ..Default::default()
            };
        }
    };

    rm::ScaleUpFabricDeviceObservation {
        device_id: id.map(|id| id.to_string()).unwrap_or_default(),
        kind: kind.into(),
        status: status.into(),
        status_reason: if status == Status::Normal {
            String::new()
        } else {
            format!("device health: {label}")
        },
        ports: ports.iter().map(port_observation).collect(),
    }
}

/// Reports one endpoint's source values without inferring interface names or peer agreement.
fn port_observation(port: &nmx::PortTopoInfo) -> rm::ScaleUpFabricPortObservation {
    let status = operational_link_health(port);
    let port_type = source_label(port.port_type, nmx::PortType::as_str_name);
    let administrative_state = source_label(port.port_admin_state, nmx::AdminState::as_str_name);
    let physical_state = source_label(port.physical_state, nmx::PhysicalPortState::as_str_name);
    let logical_state = source_label(port.logical_state, nmx::LogicalLinkState::as_str_name);

    let status_reason = match status {
        Some(Status::Normal) => String::new(),
        Some(_) => format!(
            "port type={port_type}, administrative={administrative_state}, physical={physical_state}, logical={logical_state}"
        ),
        None if port.port_admin_state == nmx::AdminState::NmxAdminStateDown as i32 => {
            "port is administratively down and excluded from link status".into()
        }
        None => format!("port type {port_type} is excluded from link status"),
    };

    rm::ScaleUpFabricPortObservation {
        port_number: port.port_num,
        port_type,
        administrative_state,
        physical_state,
        logical_state,
        peer_device_id: port
            .peer_port_device_uid
            .map(|id| id.to_string())
            .unwrap_or_default(),
        peer_port_number: port.peer_port_num,
        status: status.unwrap_or(Status::Unknown).into(),
        status_reason,
        included_in_link_status: status.is_some(),
    }
}

/// Retains controller and node-list conditions even when topology has no corresponding device.
pub(super) fn source_reasons(samples: &FabricSamples) -> String {
    let mut reasons = BTreeSet::new();

    if let Ok(domain) = &samples.domain {
        if domain.control_plane_state
            != nmx::ControlPlaneState::NmxControlPlaneStateConfigured as i32
        {
            reasons.insert(format!(
                "control plane: {}",
                source_label(
                    domain.control_plane_state,
                    nmx::ControlPlaneState::as_str_name
                )
            ));
        }

        if reported_health(
            domain.nmx_controller_health,
            nmx::NmxControllerHealth::Unknown,
            nmx::NmxControllerHealth::Healthy,
        ) != Status::Normal
        {
            reasons.insert(format!(
                "controller health: {}",
                source_label(
                    domain.nmx_controller_health,
                    nmx::NmxControllerHealth::as_str_name
                )
            ));
        }
    }

    if let Ok(nodes) = &samples.switch_nodes {
        for node in nodes.node_info_list.iter().filter(|node| {
            node.num_switches > 0 || observation_identity(node.loc.as_ref()).is_some()
        }) {
            if reported_health(
                node.node_health,
                nmx::SwitchNodeHealth::NmxSwitchNodeHealthUnknown,
                nmx::SwitchNodeHealth::NmxSwitchNodeHealthHealthy,
            ) != Status::Normal
            {
                reasons.insert(format!(
                    "switch-node health: {}",
                    source_label(node.node_health, nmx::SwitchNodeHealth::as_str_name)
                ));
            }
        }
    }

    if let Ok(nodes) = &samples.compute_nodes {
        for node in nodes
            .node_info_list
            .iter()
            .filter(|node| node.num_gpus > 0 || observation_identity(node.loc.as_ref()).is_some())
        {
            if reported_health(
                node.node_health,
                nmx::ComputeNodeHealth::NmxComputeNodeHealthUnknown,
                nmx::ComputeNodeHealth::NmxComputeNodeHealthHealthy,
            ) != Status::Normal
            {
                reasons.insert(format!(
                    "compute-node health: {}",
                    source_label(node.node_health, nmx::ComputeNodeHealth::as_str_name)
                ));
            }
        }
    }

    reasons.into_iter().collect::<Vec<_>>().join("; ")
}

/// Uses generated enum labels and preserves unrecognized source numbers as decimal text.
fn source_label<E>(raw: i32, label: fn(&E) -> &'static str) -> String
where
    E: TryFrom<i32>,
{
    E::try_from(raw)
        .map(|state| label(&state).to_owned())
        .unwrap_or_else(|_| raw.to_string())
}
