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

use crate::domain::node::*;
use crate::domain::rack::NodeConfig;
use crate::nodes::compute_gb200_nvidia::NvidiaGb200Compute;
use crate::nodes::nvfwupd_adapter;
use crate::transport::redfish_client::NvidiaMnnvlinkTopology;
use crate::utilities::error::{Result, RmsError};

/// NVIDIA LP30 compute node.
///
/// LP30 uses the standard NVIDIA compute-tray Redfish power and topology
/// operations. Firmware workflows select the upstream NVFWUPD LP30 server
/// profile and reuse its GB-family target implementation.
pub struct NvidiaLp30Compute {
    inner: NvidiaGb200Compute,
}

impl NvidiaLp30Compute {
    pub fn from_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        if config.node_type != NodeType::ComputeLp30Nvidia {
            return Err(RmsError::unimplemented(
                "create_node",
                config.node_type.as_str(),
            ));
        }

        NvidiaGb200Compute::from_config(config, rack_id).map(|inner| Self { inner })
    }

    pub async fn get_mnnvlink_topology(&self) -> Result<NvidiaMnnvlinkTopology> {
        self.inner.get_mnnvlink_topology().await
    }

    fn nvfwupd_target_config(&self) -> nvfwupd::workflow::TargetConfig {
        self.inner.nvfwupd_target_config()
    }
}

#[async_trait]
impl Node for NvidiaLp30Compute {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn rack_id(&self) -> &str {
        self.inner.rack_id()
    }

    fn node_type(&self) -> NodeType {
        NodeType::ComputeLp30Nvidia
    }

    fn get_info(&self) -> HashMap<String, String> {
        let mut info = self.inner.get_info();
        info.insert(
            "type".to_owned(),
            NodeType::ComputeLp30Nvidia.as_str().to_owned(),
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

    async fn get_firmware_inventory(&self) -> Result<Vec<FirmwareInfo>> {
        let _op_guard = self.inner.op_lock.lock().await;

        tracing::debug!(node = %self.id(), node_type = %self.node_type(), "get_firmware_inventory via NVFWUPD");
        let inventory = self
            .inner
            .firmware_workflow()
            .get_firmware_inventory(self.nvfwupd_target_config())
            .await
            .map_err(nvfwupd_adapter::map_error)?;
        Ok(inventory
            .into_iter()
            .map(nvfwupd_adapter::to_firmware_info)
            .collect())
    }

    async fn compare_firmware_metadata(
        &self,
        metadata: &[FirmwareVersionMetadata],
    ) -> Result<Vec<FirmwareMetadataComparison>> {
        // LP30 is BMC-only: don't use the GB200 host/Flint fallback for missing inventory.
        let _op_guard = self.inner.op_lock.lock().await;
        self.inner
            .firmware_workflow()
            .compare_firmware_metadata(self.nvfwupd_target_config(), metadata)
            .await
            .map_err(nvfwupd_adapter::map_error)
    }

    async fn compare_firmware_packages(
        &self,
        firmware_files: &[String],
    ) -> Result<FirmwareVersionCheckSummary> {
        self.inner.compare_firmware_packages(firmware_files).await
    }

    async fn verify_firmware_package_versions(
        &self,
        targets: &[FirmwareTarget],
    ) -> Result<FirmwareVersionCheckSummary> {
        let _op_guard = self.inner.op_lock.lock().await;

        tracing::info!(node = %self.id(), node_type = %self.node_type(), "verify_firmware_package_versions via NVFWUPD");
        self.inner
            .verify_oob_firmware_package_versions(targets)
            .await
    }

    async fn update_firmware(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
        options: FirmwareUpdateOptions,
    ) -> Result<FirmwareUpdateOutcome> {
        let _op_guard = self.inner.op_lock.lock().await;

        tracing::info!(
            node = %self.id(),
            node_type = %self.node_type(),
            component = %target.component,
            file = %target.firmware_file,
            "update_firmware via NVFWUPD"
        );
        let request = nvfwupd_adapter::to_update_request(target, force_update, options);
        let expected_inventory = self
            .expected_inventory_policy()
            .map(|policy| policy.ap_names.as_ref().to_vec());
        let outcome = self
            .inner
            .firmware_workflow()
            .update_firmware_with_expected_inventory(
                self.nvfwupd_target_config(),
                request,
                expected_inventory,
            )
            .await
            .map_err(nvfwupd_adapter::map_error)?;
        Ok(nvfwupd_adapter::map_outcome(outcome))
    }

    async fn start_firmware_upload(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
    ) -> Result<String> {
        match self
            .update_firmware(target, force_update, FirmwareUpdateOptions::default())
            .await?
        {
            FirmwareUpdateOutcome::Started(handle) => Ok(handle.task_id),
            FirmwareUpdateOutcome::Completed(summary) => Err(RmsError::internal(format!(
                "LP30 firmware update completed without task id: {}",
                summary.message
            ))),
            FirmwareUpdateOutcome::Skipped { reason } => Err(RmsError::already_exists(reason)),
        }
    }

    async fn poll_firmware_task(&self, task_id: &str) -> Result<FirmwareTaskStatus> {
        let _op_guard = self.inner.op_lock.lock().await;

        tracing::debug!(node = %self.id(), node_type = %self.node_type(), task_id, "poll_firmware_task via NVFWUPD");
        let status = self
            .inner
            .firmware_workflow()
            .get_task_status(self.nvfwupd_target_config(), task_id)
            .await
            .map_err(nvfwupd_adapter::map_error)?;
        Ok(nvfwupd_adapter::to_task_status(status))
    }

    async fn activate_firmware_with(
        &self,
        request: FirmwareActivationRequest,
    ) -> Result<FirmwareActivationSummary> {
        let _op_guard = self.inner.op_lock.lock().await;

        tracing::info!(node = %self.id(), node_type = %self.node_type(), "activate_firmware via NVFWUPD");
        let (workflow, request) = self.inner.prepare_firmware_activation(request).await?;

        let summary = workflow
            .activate_firmware(self.nvfwupd_target_config(), request)
            .await
            .map_err(nvfwupd_adapter::map_error)?;
        Ok(nvfwupd_adapter::map_activation_summary(summary))
    }

    async fn activate_firmware(&self) -> Result<()> {
        self.activate_firmware_with(FirmwareActivationRequest {
            mode: FirmwareActivationMode::FullGb200Compute,
            cancellation: None,
        })
        .await
        .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::rack::{Endpoint, EndpointConfig, EndpointCredentials};

    fn config() -> NodeConfig {
        NodeConfig {
            id: "c-01".into(),
            node_type: NodeType::ComputeLp30Nvidia,
            bmc_endpoint: Some(EndpointConfig::with_credentials(
                Endpoint {
                    ip_address: "10.0.0.1".into(),
                    mac_address: "aa:bb:cc:dd:ee:ff".into(),
                    port: 8443,
                    host_name: None,
                },
                Some(EndpointCredentials::new("admin", "secret")),
                true,
            )),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        }
    }

    #[test]
    fn from_config_reports_lp30_type() {
        let compute = NvidiaLp30Compute::from_config(&config(), "rack-01").unwrap();

        assert_eq!(compute.node_type(), NodeType::ComputeLp30Nvidia);
        assert_eq!(
            compute.get_info()["type"],
            NodeType::ComputeLp30Nvidia.as_str()
        );
    }

    #[test]
    fn nvfwupd_target_config_uses_lp30_server_type() {
        let compute = NvidiaLp30Compute::from_config(&config(), "rack-01").unwrap();
        let cfg = compute.nvfwupd_target_config();

        assert_eq!(cfg.ip, "10.0.0.1");
        assert_eq!(cfg.port, Some(8443));
        assert_eq!(cfg.username, "admin");
        assert_eq!(cfg.password, "secret");
        assert_eq!(cfg.server_type, nvfwupd::workflow::ServerType::LP30);
        assert!(!cfg.verify_tls);
    }

    #[tokio::test]
    async fn metadata_comparison_leaves_host_only_components_unverified() {
        let bmc = redfish_test_support::RedfishSimulator::builder()
            .add_gb200_compute(0)
            .start()
            .await;
        let mut config = config();
        let endpoint = config.bmc_endpoint.as_mut().unwrap();
        endpoint.endpoint.ip_address = "127.0.0.1".into();
        endpoint.endpoint.port = bmc.ports()[0];
        endpoint.credentials = Some(EndpointCredentials::new("admin", "password"));
        let node = NvidiaLp30Compute::from_config(&config, "rack-01").unwrap();
        let entry = FirmwareVersionMetadata {
            component: "CX8".into(),
            version: "1.0".into(),
            bundle: "BMC".into(),
            ..Default::default()
        };

        let rows = node.compare_firmware_metadata(&[entry]).await.unwrap();

        assert_eq!(rows.len(), 1);
        assert!(rows[0].installed.is_empty());
        assert_eq!(
            rows[0].status,
            nvfwupd::workflow::FirmwareMetadataStatus::Unverified
        );
        assert!(rows[0].reason.contains("no Redfish instance"), "{rows:?}");
    }

    #[test]
    fn runtime_firmware_profile_does_not_replace_lp30_node_identity() {
        let mut config = config();
        let mut runtime =
            crate::nodes::compute_gb200_nvidia::default_compute_config(config.node_type);
        runtime.nvfwupd_server_profile = NvfwupdServerProfile::ComputeGb300;
        config.runtime_config = Some(NodeRuntimeConfig::RedfishNvfwupdCompute(runtime));

        let compute = NvidiaLp30Compute::from_config(&config, "rack-01").unwrap();

        assert_eq!(compute.node_type(), NodeType::ComputeLp30Nvidia);
        assert_eq!(
            compute.nvfwupd_target_config().server_type,
            nvfwupd::workflow::ServerType::GB300
        );
    }

    #[test]
    fn rejects_other_compute_node_types() {
        let mut config = config();
        config.node_type = NodeType::ComputeGb200Nvidia;

        let error = NvidiaLp30Compute::from_config(&config, "rack-01")
            .err()
            .expect("GB200 config should be rejected");

        assert!(error.message.contains("compute_gb200_nvidia"));
    }
}
