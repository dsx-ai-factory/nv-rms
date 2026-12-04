/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Device and port evidence retained by live inspection.

use super::*;

use nmx::device_topo_info::Device;
use rm::ScaleUpFabricReportedStatus as Status;

fn project_device_samples(
    samples: &FabricSamples,
    computes: Vec<ComputeEvidence>,
) -> rm::InspectScaleUpFabricsResponse {
    let switches = vec![switch_observation("s1", Some(true), 5)];
    let mut fabric = controller_observation("s1");

    apply_samples(&mut fabric, samples, switches.iter(), &computes);

    let mut response = rm::InspectScaleUpFabricsResponse::default();

    projection::project_observation(&mut response, vec![fabric], switches, computes);

    response
}

#[test]
fn multiple_devices_group_once_per_caller_node_without_losing_ports() {
    let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1), ("rack-A", 1)]);
    let topology = samples.topology.as_mut().unwrap();
    let mut second_switch = topology.device_topo_info[0].clone();

    if let Some(Device::SwitchTopoInfo(device)) = second_switch.device.as_mut() {
        device.device_uid = Some(43);
    }

    topology.device_topo_info.push(second_switch);

    for (index, entry) in topology.device_topo_info.iter_mut().enumerate() {
        if let Some(Device::GpuTopoInfo(device)) = entry.device.as_mut() {
            device.device_uid = Some(100 + index as u64);

            device.port_topo_info = vec![nmx::PortTopoInfo {
                port_num: Some(7),
                port_type: 1,
                port_admin_state: 1,
                physical_state: 5,
                logical_state: 4,
                ..Default::default()
            }];
        }
    }

    let response = project_device_samples(&samples, vec![compute_observation("c1", 1)]);

    let fabric = &response.fabrics[0];

    assert_eq!(fabric.switch_node_ids, ["s1"]);
    assert_eq!(fabric.compute_node_ids, ["c1"]);
    assert_eq!(fabric.nodes.len(), 2);
    assert!(fabric.unassociated_devices.is_empty());

    for (node_id, kind, ids) in [
        ("s1", rm::ScaleUpFabricDeviceKind::Switch, ["42", "43"]),
        ("c1", rm::ScaleUpFabricDeviceKind::Gpu, ["101", "102"]),
    ] {
        let node = fabric
            .nodes
            .iter()
            .find(|node| node.node_id == node_id)
            .unwrap();

        assert_eq!(node.devices.len(), 2);
        assert_eq!(node.status, Status::Normal as i32);

        for id in ids {
            let device = node
                .devices
                .iter()
                .find(|device| device.device_id == id)
                .unwrap();

            assert_eq!(device.kind, kind as i32);
            assert_eq!(device.status, Status::Normal as i32);
            assert_eq!(device.ports.len(), 1);
            assert_eq!(device.ports[0].status, Status::Normal as i32);
        }
    }
}

#[test]
fn omitted_compute_inventory_keeps_unassociated_gpus_without_matching_errors() {
    for failed_identity in [false, true] {
        let samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);
        let mut computes = Vec::new();

        if failed_identity {
            let mut compute = compute_observation("c1", 1);
            compute.location = None;
            compute.reads.get_mut("identity").unwrap().collected = false;

            record_read_error(&mut compute.reads, "identity", "resource read failed");
            computes.push(compute);
        }

        let response = project_device_samples(&samples, computes);

        let fabric = &response.fabrics[0];

        assert!(fabric.compute_node_ids.is_empty());
        assert_eq!(fabric.nodes.len(), 1);
        assert_eq!(fabric.unassociated_devices.len(), 1);

        assert_eq!(
            fabric.unassociated_devices[0].kind,
            rm::ScaleUpFabricDeviceKind::Gpu as i32
        );

        assert_eq!(fabric.unassociated_devices[0].status, Status::Normal as i32);
        assert_eq!(fabric.inspection_errors.is_empty(), !failed_identity);
        assert_eq!(response.discovery_errors.is_empty(), !failed_identity);
    }
}

#[test]
fn included_and_excluded_ports_keep_states_and_match_link_status() {
    for fault in [false, true] {
        let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);

        let Some(Device::SwitchTopoInfo(device)) =
            samples.topology.as_mut().unwrap().device_topo_info[0]
                .device
                .as_mut()
        else {
            panic!("expected switch topology");
        };

        device.port_topo_info = [(2, 1), (2, 2), (4, 1), (5, 1)]
            .into_iter()
            .enumerate()
            .map(|(index, (port_type, port_admin_state))| nmx::PortTopoInfo {
                port_num: Some(index as u64),
                port_type,
                port_admin_state,
                physical_state: 5,
                logical_state: if fault || index > 0 { 1 } else { 4 },
                ..Default::default()
            })
            .collect();

        let response = project_device_samples(&samples, vec![compute_observation("c1", 1)]);

        let fabric = &response.fabrics[0];
        let node = fabric.nodes.iter().find(|n| n.node_id == "s1").unwrap();
        let ports = &node.devices[0].ports;

        let expected = if fault {
            Status::Abnormal
        } else {
            Status::Normal
        } as i32;

        assert_eq!(ports.len(), 4);
        assert_eq!(ports[0].status, expected);
        assert!(ports[0].included_in_link_status);
        assert_eq!(fabric.component_status.as_ref().unwrap().links, expected);
        assert_eq!(node.status, expected);
        assert_eq!(node.devices[0].status, Status::Normal as i32);
        assert_eq!(ports[0].port_type, "NMX_PORT_TYPE_SWITCH_ACCESS");
        assert_eq!(ports[0].administrative_state, "NMX_ADMIN_STATE_UP");
        assert_eq!(ports[0].physical_state, "NMX_PORT_PHYS_STATE_LINKUP");
        assert_eq!(ports[1].administrative_state, "NMX_ADMIN_STATE_DOWN");
        assert_eq!(ports[2].port_type, "NMX_PORT_TYPE_FNM");
        assert_eq!(ports[3].port_type, "NMX_PORT_TYPE_HCA");

        for port in &ports[1..] {
            assert!(!port.included_in_link_status);
            assert_eq!(port.status, Status::Unknown as i32);
            assert_eq!(port.logical_state, "NMX_LOGICAL_LINK_STATE_DOWN");
            assert!(!port.status_reason.is_empty());
        }
    }
}

#[test]
fn unknown_enum_numbers_and_unknown_labels_remain_unknown_port_observations() {
    for (raw, labels) in [
        ([901, 902, 903, 904], ["901", "902", "903", "904"]),
        (
            [0, 0, 0, 0],
            [
                "NMX_PORT_TYPE_UNDEFINED",
                "NMX_ADMIN_STATE_UNKNOWN",
                "NMX_PORT_PHYS_STATE_NO_CHANGE",
                "NMX_LOGICAL_LINK_NO_CHANGE",
            ],
        ),
    ] {
        let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);

        let Some(Device::SwitchTopoInfo(device)) =
            samples.topology.as_mut().unwrap().device_topo_info[0]
                .device
                .as_mut()
        else {
            panic!("expected switch topology");
        };

        let port = &mut device.port_topo_info[0];
        port.port_type = raw[0];
        port.port_admin_state = raw[1];
        port.physical_state = raw[2];
        port.logical_state = raw[3];

        let response = project_device_samples(&samples, vec![compute_observation("c1", 1)]);

        let fabric = &response.fabrics[0];
        let node = fabric.nodes.iter().find(|n| n.node_id == "s1").unwrap();
        let port = &node.devices[0].ports[0];

        assert_eq!(
            [
                port.port_type.as_str(),
                port.administrative_state.as_str(),
                port.physical_state.as_str(),
                port.logical_state.as_str()
            ],
            labels
        );

        assert!(port.included_in_link_status);
        assert_eq!(port.status, Status::Unknown as i32);

        assert_eq!(
            fabric.component_status.as_ref().unwrap().links,
            Status::Unknown as i32
        );
    }
}

#[test]
fn node_list_fault_changes_node_status_without_changing_device_health() {
    for compute_fault in [false, true] {
        let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);

        if compute_fault {
            samples.compute_nodes.as_mut().unwrap().node_info_list[0].node_health = 2;
        } else {
            samples.switch_nodes.as_mut().unwrap().node_info_list[0].node_health = 2;
        }

        let response = project_device_samples(&samples, vec![compute_observation("c1", 1)]);

        let fabric = &response.fabrics[0];
        let affected = if compute_fault { "c1" } else { "s1" };
        let node = fabric.nodes.iter().find(|n| n.node_id == affected).unwrap();

        assert_eq!(node.status, Status::Abnormal as i32);
        assert!(!node.status_reason.is_empty());
        assert_eq!(node.devices[0].status, Status::Normal as i32);
        assert_eq!(fabric.status, Status::Abnormal as i32);
        assert!(fabric.inspection_errors.is_empty());
    }
}

#[test]
fn missing_reads_and_port_shortfalls_retain_evidence_and_unknown_precedence() {
    for shortfall in [false, true] {
        let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);

        if shortfall {
            let Some(Device::SwitchTopoInfo(device)) =
                samples.topology.as_mut().unwrap().device_topo_info[0]
                    .device
                    .as_mut()
            else {
                panic!("expected switch topology");
            };

            device.num_ports = 2;
        } else {
            samples.domain = Err("controller unavailable".into());
            samples.switch_nodes = Err("switch nodes unavailable".into());
        }

        let response = project_device_samples(&samples, vec![compute_observation("c1", 1)]);

        let fabric = &response.fabrics[0];
        let node = fabric.nodes.iter().find(|n| n.node_id == "s1").unwrap();

        assert_eq!(fabric.status, Status::Unknown as i32);
        assert_eq!(node.status, Status::Unknown as i32);
        assert!(!node.status_reason.is_empty());
        assert_eq!(node.devices[0].status, Status::Normal as i32);
        assert_eq!(node.devices[0].ports.len(), 1);
        assert_eq!(node.devices[0].ports[0].status, Status::Normal as i32);
        assert!(!fabric.inspection_errors.is_empty());

        assert_eq!(
            fabric.component_status.as_ref().unwrap().links,
            if shortfall {
                Status::Unknown
            } else {
                Status::Normal
            } as i32
        );
    }
}

#[test]
fn fabric_faults_without_corresponding_devices_have_explanations() {
    for controller_fault in [false, true] {
        let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);

        if controller_fault {
            samples.domain.as_mut().unwrap().nmx_controller_health = 2;
        } else {
            samples
                .switch_nodes
                .as_mut()
                .unwrap()
                .node_info_list
                .push(nmx::SwitchNodeInfo {
                    loc: Some(nmx::LocationInfo {
                        chassis_serial_number: "rack-A".into(),
                        tray_index: 77,
                        location: None,
                    }),
                    node_health: 2,
                    num_switches: 1,
                    ..Default::default()
                });
        }

        let response = project_device_samples(&samples, vec![compute_observation("c1", 1)]);

        let fabric = &response.fabrics[0];

        assert_eq!(fabric.status, Status::Abnormal as i32);
        assert!(!fabric.status_reason.is_empty());
        assert_eq!(fabric.nodes.len(), 2);

        assert!(
            fabric
                .nodes
                .iter()
                .all(|node| node.status == Status::Normal as i32)
        );

        assert!(fabric.inspection_errors.is_empty());
    }
}

#[test]
fn local_and_peer_identifier_presence_survive_projection_independently() {
    for (device_uid, port_num, peer_uid, peer_num, id, peer_id) in [
        (None, Some(0), Some(19), None, "", "19"),
        (Some(0), None, None, Some(0), "0", ""),
        (Some(23), Some(17), Some(0), Some(29), "23", "0"),
    ] {
        let mut samples = hardware_samples("rack-A", 5, 1, &[("rack-A", 1)]);

        for entry in &mut samples.topology.as_mut().unwrap().device_topo_info {
            let (uid, ports) = match entry.device.as_mut().unwrap() {
                Device::SwitchTopoInfo(device) => {
                    (&mut device.device_uid, &mut device.port_topo_info)
                }
                Device::GpuTopoInfo(device) => (&mut device.device_uid, &mut device.port_topo_info),
            };

            *uid = device_uid;

            *ports = vec![nmx::PortTopoInfo {
                port_num,
                peer_port_device_uid: peer_uid,
                peer_port_num: peer_num,
                port_type: 1,
                port_admin_state: 1,
                physical_state: 5,
                logical_state: 4,
                ..Default::default()
            }];
        }

        let response = project_device_samples(&samples, Vec::new());

        let devices: Vec<_> = response.fabrics[0]
            .nodes
            .iter()
            .flat_map(|node| &node.devices)
            .chain(&response.fabrics[0].unassociated_devices)
            .collect();

        assert_eq!(devices.len(), 2);

        for device in devices {
            assert_eq!(device.device_id, id);
            assert_eq!(device.ports[0].port_number, port_num);
            assert_eq!(device.ports[0].peer_device_id, peer_id);
            assert_eq!(device.ports[0].peer_port_number, peer_num);
        }
    }
}
