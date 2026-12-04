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

use std::collections::HashMap;

use async_trait::async_trait;

use crate::domain::node::{
    ExpectedInventoryPolicy, FirmwareActivationRequest, FirmwareActivationSummary, FirmwareInfo,
    FirmwareTarget, FirmwareTaskStatus, FirmwareUpdateOptions, FirmwareUpdateOutcome, Node,
    NodeType, PowerOp, PowerState, PowerTargetType,
};
use crate::domain::rack::NodeConfig;
use crate::nodes::powershelf_gb200_delta::PowershelfGb200Delta;
use crate::utilities::error::{Result, RmsError};

/// Delta GB300 powershelf node.
///
/// GB200 and GB300 Delta powershelves expose the same Delta OEM Redfish tree.
/// This wrapper keeps the concrete GB300 node identity while delegating power
/// and firmware behavior to the shared GB200 Delta implementation.
pub struct PowershelfGb300Delta {
    inner: PowershelfGb200Delta,
}

impl PowershelfGb300Delta {
    /// Builds a Delta GB300 shelf node backed by a GB200 Delta node.
    ///
    /// # Errors
    ///
    /// Returns `Unimplemented` if `config.node_type` is not
    /// `PowershelfGb300Delta`, or any error from
    /// [`PowershelfGb200Delta::from_config`].
    ///
    /// # Examples
    ///
    /// ```
    /// use rackmanagementservice::domain::node::{Node, NodeType};
    /// use rackmanagementservice::domain::rack::NodeConfig;
    /// use rackmanagementservice::nodes::powershelf_gb300_delta::PowershelfGb300Delta;
    ///
    /// let config = NodeConfig::new("ps-0", NodeType::PowershelfGb300Delta, "192.0.2.10");
    /// let shelf = PowershelfGb300Delta::from_config(&config, "rack-1")?;
    /// assert_eq!(shelf.node_type(), NodeType::PowershelfGb300Delta);
    ///
    /// let other = NodeConfig::new("ps-1", NodeType::PowershelfGb200Delta, "192.0.2.11");
    /// assert!(PowershelfGb300Delta::from_config(&other, "rack-1").is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        if config.node_type != NodeType::PowershelfGb300Delta {
            return Err(RmsError::unimplemented(
                "create_node",
                config.node_type.as_str(),
            ));
        }

        let mut gb200_config = config.clone();
        gb200_config.node_type = NodeType::PowershelfGb200Delta;
        PowershelfGb200Delta::from_config(&gb200_config, rack_id).map(|inner| Self { inner })
    }
}

#[async_trait]
impl Node for PowershelfGb300Delta {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn rack_id(&self) -> &str {
        self.inner.rack_id()
    }

    fn node_type(&self) -> NodeType {
        NodeType::PowershelfGb300Delta
    }

    fn get_info(&self) -> HashMap<String, String> {
        let mut info = self.inner.get_info();
        info.insert(
            "type".to_owned(),
            NodeType::PowershelfGb300Delta.as_str().to_owned(),
        );
        info
    }

    fn expected_inventory_policy(&self) -> Option<&ExpectedInventoryPolicy> {
        self.inner.expected_inventory_policy()
    }

    async fn get_power_state(&self) -> Result<PowerState> {
        self.inner.get_power_state().await
    }

    async fn set_power_state(&self, op: PowerOp, target: PowerTargetType) -> Result<()> {
        self.inner.set_power_state(op, target).await
    }

    async fn compare_firmware_packages(
        &self,
        firmware_files: &[String],
    ) -> Result<crate::domain::node::FirmwareVersionCheckSummary> {
        self.inner.compare_firmware_packages(firmware_files).await
    }

    async fn compare_firmware_metadata(
        &self,
        metadata: &[crate::domain::node::FirmwareVersionMetadata],
    ) -> Result<Vec<crate::domain::node::FirmwareMetadataComparison>> {
        self.inner.compare_firmware_metadata(metadata).await
    }

    async fn get_firmware_inventory(&self) -> Result<Vec<FirmwareInfo>> {
        self.inner.get_firmware_inventory().await
    }

    async fn update_firmware(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
        options: FirmwareUpdateOptions,
    ) -> Result<FirmwareUpdateOutcome> {
        self.inner
            .update_firmware(target, force_update, options)
            .await
    }

    async fn poll_firmware_task(&self, task_id: &str) -> Result<FirmwareTaskStatus> {
        self.inner.poll_firmware_task(task_id).await
    }

    async fn activate_firmware_with(
        &self,
        request: FirmwareActivationRequest,
    ) -> Result<FirmwareActivationSummary> {
        self.inner.activate_firmware_with(request).await
    }

    async fn activate_firmware(&self) -> Result<()> {
        self.inner.activate_firmware().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::rack::{Endpoint, EndpointConfig, EndpointCredentials};
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn test_config() -> NodeConfig {
        NodeConfig {
            id: "ps-01".into(),
            node_type: NodeType::PowershelfGb300Delta,
            bmc_endpoint: Some(EndpointConfig::with_credentials(
                Endpoint {
                    ip_address: "10.0.0.5".into(),
                    mac_address: "aa:bb:cc:dd:ee:ff".into(),
                    port: 8443,
                    host_name: None,
                },
                Some(EndpointCredentials::new("admin", "pass")),
                true,
            )),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        }
    }

    fn test_node(base_url: &str) -> PowershelfGb300Delta {
        let mut powershelf = PowershelfGb300Delta::from_config(&test_config(), "rack-01").unwrap();
        powershelf.inner.replace_redfish_for_test(base_url);
        powershelf
    }

    #[test]
    fn from_config_reports_gb300_delta_type() {
        let powershelf = PowershelfGb300Delta::from_config(&test_config(), "rack-01").unwrap();

        assert_eq!(powershelf.node_type(), NodeType::PowershelfGb300Delta);
        assert_eq!(
            powershelf.get_info()["type"],
            NodeType::PowershelfGb300Delta.as_str()
        );
        assert_eq!(powershelf.get_info()["host"], "10.0.0.5");
    }

    #[tokio::test]
    async fn get_power_state_delegates_to_shared_delta_tree() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/redfish/v1/Chassis"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "Members": [{ "@odata.id": "/redfish/v1/Chassis/chassis" }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/redfish/v1/Chassis/chassis"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "Manufacturer": "DELTA",
                "PowerSubsystem": {
                    "@odata.id": "/redfish/v1/Chassis/chassis/PowerSubsystem"
                }
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/redfish/v1/Chassis/chassis/PowerSubsystem"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "PowerSupplies": {
                    "@odata.id": "/redfish/v1/Chassis/chassis/PowerSubsystem/PowerSupplies"
                }
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(
                "/redfish/v1/Chassis/chassis/PowerSubsystem/PowerSupplies",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "Members": [{
                    "@odata.id": "/redfish/v1/Chassis/chassis/PowerSubsystem/PowerSupplies/1"
                }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(
                "/redfish/v1/Chassis/chassis/PowerSubsystem/PowerSupplies/1",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "Oem": { "deltaenergysystems": { "Power": true } }
            })))
            .mount(&server)
            .await;
        let powershelf = test_node(&server.uri());

        assert_eq!(powershelf.get_power_state().await.unwrap(), PowerState::On);
    }

    #[tokio::test]
    async fn set_power_state_delegates_to_shared_delta_action() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/redfish/v1/PowerEquipment/PowerShelves"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "Members": [{
                    "@odata.id": "/redfish/v1/PowerEquipment/PowerShelves/1"
                }]
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/redfish/v1/PowerEquipment/PowerShelves/1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "EquipmentType": "PowerShelf",
                "Manufacturer": "DELTA",
                "Oem": {
                    "deltaenergysystems": {
                        "Actions": {
                            "#PowerShelf.TurnOnPSUs": {
                                "target": "/redfish/v1/PowerEquipment/PowerShelves/1/Oem/deltaenergysystems/Actions/PowerShelf.TurnOnPSUs"
                            },
                            "#PowerShelf.TurnOffPSUs": {
                                "target": "/redfish/v1/PowerEquipment/PowerShelves/1/Oem/deltaenergysystems/Actions/PowerShelf.TurnOffPSUs"
                            }
                        }
                    }
                }
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path(
                "/redfish/v1/PowerEquipment/PowerShelves/1/Oem/deltaenergysystems/Actions/PowerShelf.TurnOffPSUs",
            ))
            .and(body_json(serde_json::json!({})))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
            .expect(3)
            .mount(&server)
            .await;
        let powershelf = test_node(&server.uri());

        // Delta has no graceful power off, so graceful requests are served as
        // ForceOff.
        for op in [PowerOp::Off, PowerOp::GracefulShutdown, PowerOp::ForceOff] {
            powershelf
                .set_power_state(op, PowerTargetType::System)
                .await
                .unwrap_or_else(|err| panic!("{op:?}: {err}"));
        }
    }
}
