/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use crate::libnmxc::{NmxcError, nmxc_model};

pub(crate) fn check_server_header_success(
    header: Option<&nmxc_model::ServerHeader>,
    operation: &'static str,
) -> Result<(), NmxcError> {
    let Some(header) = header else {
        return Err(NmxcError::MissingServerHeader { operation });
    };
    if header.return_code == nmxc_model::StReturnCode::NmxStSuccess as i32 {
        Ok(())
    } else {
        Err(NmxcError::NmxReturnCode {
            return_code: header.return_code,
            operation,
        })
    }
}

/// Finds an exact file/key pair in the controller's key/value response variant.
/// Missing configuration, file-content responses, and absent keys return `None`.
pub fn find_static_config_value(
    response: &nmxc_model::StaticConfigResponse,
    config_file_name: &str,
    key: &str,
) -> Option<String> {
    let config = response
        .static_config
        .as_ref()
        .and_then(|static_config| static_config.config.as_ref())?;

    let nmxc_model::static_config::Config::ConfigKeyVals(values) = config else {
        return None;
    };

    values
        .config_key_val
        .iter()
        .find(|entry| entry.config_file_name == config_file_name && entry.key == key)
        .map(|entry| entry.value.clone())
}

pub(crate) fn static_config_file_values(
    response: &nmxc_model::StaticConfigResponse,
) -> Vec<nmxc_model::ConfigKeyVal> {
    response
        .static_config
        .as_ref()
        .and_then(|static_config| static_config.config.as_ref())
        .and_then(|config| {
            if let nmxc_model::static_config::Config::ConfigFileContents(files) = config {
                Some(files)
            } else {
                None
            }
        })
        .into_iter()
        .flat_map(|contents| &contents.config_file_content)
        .flat_map(parse_static_config_file)
        .collect()
}

fn parse_static_config_file(
    config_file: &nmxc_model::ConfigFileContent,
) -> Vec<nmxc_model::ConfigKeyVal> {
    config_file
        .config_file_content
        .lines()
        .filter_map(|line| {
            let line = line.trim();

            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                return None;
            }

            // A value in a whitespace-delimited record may itself contain '='.
            let separator =
                line.find(|character: char| character == '=' || character.is_whitespace())?;

            let (key, value) = line.split_at(separator);
            let value = value.trim_start();
            let value = value.strip_prefix('=').unwrap_or(value);
            let key = key.trim();

            if key.is_empty() {
                return None;
            }

            Some(nmxc_model::ConfigKeyVal {
                config_file_name: config_file.config_file_name.clone(),
                key: key.to_owned(),
                value: value.trim().to_owned(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use prost::Message;

    #[test]
    fn domain_wire_preserves_configured_state_and_independent_unhealthy_controller() {
        let wire = [0x0a, 0x02, 0x20, 0x01, 0x18, 0x03, 0x30, 0x03];
        let domain = nmxc_model::DomainStateInfo::decode(wire.as_slice()).unwrap();

        assert!(
            check_server_header_success(domain.server_header.as_ref(), "GetDomainStateInfo")
                .is_ok()
        );

        assert_eq!(domain.control_plane_state, 3);
        assert_eq!(domain.nmx_controller_health, 3);
        assert_eq!(domain.encode_to_vec(), wire);
    }

    #[test]
    fn domain_wire_preserves_unknown_enum_values_and_unknown_return_codes() {
        let wire = [
            0x0a, 0x03, 0x20, 0x8f, 0x07, 0x18, 0x8d, 0x07, 0x30, 0x8e, 0x07,
        ];

        let domain = nmxc_model::DomainStateInfo::decode(wire.as_slice()).unwrap();

        let error =
            check_server_header_success(domain.server_header.as_ref(), "GetDomainStateInfo")
                .unwrap_err();

        assert!(nmxc_model::StReturnCode::try_from(911).is_err());
        assert_eq!(domain.control_plane_state, 909);
        assert_eq!(domain.nmx_controller_health, 910);
        assert_eq!(domain.encode_to_vec(), wire);
        assert_eq!(error.nmx_return_code(), Some(911));
    }

    #[test]
    fn membership_wire_preserves_alphanumeric_chassis_and_zero_position() {
        let location_wire = [
            0x12, 0x08, b'r', b'a', b'c', b'k', b'-', b'A', b'0', b'1', 0x20, 0x00, 0x32, 0x04,
            0x10, 0x00, 0x18, 0x07,
        ];

        let mut node_wire = vec![0x0a, location_wire.len() as u8];

        node_wire.extend_from_slice(&location_wire);
        node_wire.extend_from_slice(&[0x10, 0x02, 0x18, 0x8d, 0x07]);

        let mut list_wire = vec![0x1a, node_wire.len() as u8];

        list_wire.extend_from_slice(&node_wire);

        let switches =
            nmxc_model::GetSwitchNodeInfoListResponse::decode(list_wire.as_slice()).unwrap();

        let computes =
            nmxc_model::GetComputeNodeInfoListResponse::decode(list_wire.as_slice()).unwrap();

        let switch = switches.node_info_list.first().unwrap();
        let location = switch.loc.as_ref().unwrap();

        assert_eq!(location.chassis_serial_number, "rack-A01");
        assert_eq!(location.tray_index, 0);
        assert_eq!(location.location.as_ref().unwrap().slot_id, 0);
        assert_eq!(location.location.as_ref().unwrap().host_id, 7);
        assert_eq!(switch.num_switches, 2);
        assert_eq!(switch.node_health, 909);
        assert_eq!(computes.node_info_list.first().unwrap().num_gpus, 2);
        assert_eq!(computes.node_info_list.first().unwrap().node_health, 909);
    }

    #[test]
    fn topology_wire_preserves_device_health_and_port_states_at_official_tags() {
        let port_wire = [
            0x08, 0x02, 0x18, 0x07, 0x20, 0x0a, 0x28, 0x03, 0x30, 0x05, 0x38, 0x04, 0xf8, 0x01,
            0x01,
        ];

        let mut switch_wire = vec![
            0x18,
            0x09,
            0x28,
            0x01,
            0x30,
            0x0b,
            0x58,
            0x02,
            0x62,
            port_wire.len() as u8,
        ];

        switch_wire.extend_from_slice(&port_wire);

        let mut device_wire = vec![0x0a, switch_wire.len() as u8];

        device_wire.extend_from_slice(&switch_wire);

        let mut topology_wire = vec![0x1a, device_wire.len() as u8];

        topology_wire.extend_from_slice(&device_wire);

        let topology = nmxc_model::FmTopologyInfo::decode(topology_wire.as_slice()).unwrap();

        let device = topology
            .device_topo_info
            .first()
            .unwrap()
            .device
            .as_ref()
            .unwrap();

        let nmxc_model::device_topo_info::Device::SwitchTopoInfo(switch) = device else {
            panic!("expected a switch topology observation");
        };

        let port = switch.port_topo_info.first().unwrap();

        assert_eq!(switch.device_uid, Some(9));
        assert_eq!(switch.system_uid, 11);
        assert_eq!(switch.device_health, 2);
        assert_eq!(switch.num_ports, 1);
        assert_eq!(port.port_type, 2);
        assert_eq!(port.port_num, Some(7));
        assert_eq!(port.peer_port_device_uid, Some(10));
        assert_eq!(port.peer_port_num, Some(3));
        assert_eq!(port.physical_state, 5);
        assert_eq!(port.logical_state, 4);
        assert_eq!(port.port_admin_state, 1);
        assert_eq!(topology.encode_to_vec(), topology_wire);
    }

    #[test]
    fn topology_wire_preserves_identifier_presence_and_independent_peer_fields() {
        for (wire, expected) in [
            (&[][..], None),
            (&[0x18, 0x00][..], Some(0)),
            (&[0x18, 0x09][..], Some(9)),
        ] {
            let switch = nmxc_model::SwitchTopoInfo::decode(wire).unwrap();
            let gpu = nmxc_model::GpuTopoInfo::decode(wire).unwrap();

            assert_eq!(switch.device_uid, expected, "switch wire: {wire:?}");
            assert_eq!(gpu.device_uid, expected, "GPU wire: {wire:?}");
            assert_eq!(switch.encode_to_vec(), wire);
            assert_eq!(gpu.encode_to_vec(), wire);
        }

        for (wire, expected) in [
            (&[][..], (None, None, None)),
            (
                &[0x18, 0x00, 0x20, 0x00, 0x28, 0x00][..],
                (Some(0), Some(0), Some(0)),
            ),
            (
                &[0x18, 0x07, 0x20, 0x09, 0x28, 0x03][..],
                (Some(7), Some(9), Some(3)),
            ),
            (&[0x20, 0x09][..], (None, Some(9), None)),
            (&[0x28, 0x03][..], (None, None, Some(3))),
        ] {
            let port = nmxc_model::PortTopoInfo::decode(wire).unwrap();

            assert_eq!(
                (port.port_num, port.peer_port_device_uid, port.peer_port_num),
                expected,
                "port wire: {wire:?}",
            );

            assert_eq!(port.encode_to_vec(), wire);
        }
    }

    #[test]
    fn gpu_topology_wire_preserves_independent_health_and_unknown_link_states() {
        let wire = [
            0x1a, 0x0b, 0x12, 0x09, 0x68, 0x03, 0x72, 0x05, 0x30, 0x08, 0x38, 0x8d, 0x07,
        ];

        let topology = nmxc_model::FmTopologyInfo::decode(wire.as_slice()).unwrap();

        let device = topology
            .device_topo_info
            .first()
            .unwrap()
            .device
            .as_ref()
            .unwrap();

        let nmxc_model::device_topo_info::Device::GpuTopoInfo(gpu) = device else {
            panic!("expected a GPU topology observation");
        };

        let port = gpu.port_topo_info.first().unwrap();

        assert_eq!(gpu.device_health, 3);
        assert_eq!(port.physical_state, 8);
        assert_eq!(port.logical_state, 909);
        assert_eq!(topology.encode_to_vec(), wire);
    }

    fn success_header() -> nmxc_model::ServerHeader {
        nmxc_model::ServerHeader {
            domain_uuid: String::new(),
            app_uuid: String::new(),
            app_ver: String::new(),
            return_code: nmxc_model::StReturnCode::NmxStSuccess as i32,
            ..Default::default()
        }
    }

    #[test]
    fn check_server_header_success_accepts_success_code() {
        assert!(check_server_header_success(Some(&success_header()), "Hello").is_ok());
    }

    #[test]
    fn check_server_header_success_rejects_missing_header() {
        let err = check_server_header_success(None, "Hello").unwrap_err();
        assert!(matches!(
            err,
            NmxcError::MissingServerHeader { operation: "Hello" }
        ));
    }

    #[test]
    fn check_server_header_success_rejects_error_code() {
        let header = nmxc_model::ServerHeader {
            return_code: nmxc_model::StReturnCode::NmxStGenericError as i32,
            ..success_header()
        };
        let err = check_server_header_success(Some(&header), "SetStaticConfig").unwrap_err();
        assert_eq!(err.nmx_return_code(), Some(3));
    }

    #[test]
    fn find_static_config_value_reads_key_value_variant() {
        let response = nmxc_model::StaticConfigResponse {
            server_header: Some(success_header()),
            static_config: Some(nmxc_model::StaticConfig {
                context: None,
                config: Some(nmxc_model::static_config::Config::ConfigKeyVals(
                    nmxc_model::ConfigKeyVals {
                        config_key_val: vec![nmxc_model::ConfigKeyVal {
                            config_file_name: "fm_config".into(),
                            key: "MNNVL_TOPOLOGY".into(),
                            value: "nested".into(),
                        }],
                    },
                )),
            }),
        };

        assert_eq!(
            find_static_config_value(&response, "fm_config", "MNNVL_TOPOLOGY").as_deref(),
            Some("nested")
        );
    }

    #[test]
    fn find_static_config_value_returns_none_without_static_config() {
        let response = nmxc_model::StaticConfigResponse {
            server_header: Some(success_header()),
            static_config: None,
        };

        assert_eq!(
            find_static_config_value(&response, "fm_config", "MNNVL_TOPOLOGY").as_deref(),
            None
        );
    }

    #[test]
    fn static_config_file_parser_preserves_equals_in_values() {
        for (line, expected) in [
            ("owned a=b", Some(("owned", "a=b"))),
            ("owned\ta=b", Some(("owned", "a=b"))),
            ("owned=a=b", Some(("owned", "a=b"))),
            ("owned = a=b", Some(("owned", "a=b"))),
            (
                "  owned \t = a=b=c two words  ",
                Some(("owned", "a=b=c two words")),
            ),
            ("owned=", Some(("owned", ""))),
            ("owned = ", Some(("owned", ""))),
            ("owned==a=b", Some(("owned", "=a=b"))),
            ("", None),
            ("   ", None),
            (" # owned a=b", None),
            (" ; owned a=b", None),
            ("=a=b", None),
            ("owned", None),
        ] {
            let file = nmxc_model::ConfigFileContent {
                config_file_name: "custom_config".into(),
                config_file_content: line.into(),
            };

            let values = parse_static_config_file(&file);

            let actual: Vec<_> = values
                .iter()
                .map(|entry| (entry.key.as_str(), entry.value.as_str()))
                .collect();

            assert_eq!(actual, expected.into_iter().collect::<Vec<_>>(), "{line:?}");

            assert!(
                values
                    .iter()
                    .all(|entry| entry.config_file_name == "custom_config")
            );
        }
    }

    #[test]
    fn static_config_file_values_parses_both_file_formats() {
        let response = nmxc_model::StaticConfigResponse {
            server_header: Some(success_header()),
            static_config: Some(nmxc_model::StaticConfig {
                context: None,
                config: Some(nmxc_model::static_config::Config::ConfigFileContents(
                    nmxc_model::ConfigFileContents {
                        config_file_content: vec![
                            nmxc_model::ConfigFileContent {
                                config_file_name: "fm_config".into(),
                                config_file_content: "# comment\nFIRST=one\nEMPTY=\n".into(),
                            },
                            nmxc_model::ConfigFileContent {
                                config_file_name: "sm_config".into(),
                                config_file_content: "; comment\nsecond two words\n".into(),
                            },
                        ],
                    },
                )),
            }),
        };

        let values = static_config_file_values(&response);

        assert_eq!(values.len(), 3);
        assert_eq!(values[0].config_file_name, "fm_config");
        assert_eq!(values[0].key, "FIRST");
        assert_eq!(values[0].value, "one");
        assert_eq!(values[1].key, "EMPTY");
        assert!(values[1].value.is_empty());
        assert_eq!(values[2].config_file_name, "sm_config");
        assert_eq!(values[2].key, "second");
        assert_eq!(values[2].value, "two words");
    }
}
