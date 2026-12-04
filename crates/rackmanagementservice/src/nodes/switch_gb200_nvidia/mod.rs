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

//! NVIDIA GB200 switch node implementation.
//!
//! Provides node construction and management workflows over NVUE, SSH/SFTP,
//! Redfish, and NVFWUPD.

mod attestation;
mod cli;
mod cluster;
mod factory_reset;
mod firmware;
mod nvue;
mod password;
mod post_config_check;
mod power;
mod scale_up_links;
mod ssh;
mod system;
mod system_image;
mod validation;

pub mod config;
pub mod mtls;

pub(crate) use self::factory_reset::FactoryResetError;
pub(crate) use self::password::SwitchSystemPasswordUpdateOutcome;
pub(crate) use self::scale_up_links::ScaleUpLinkChange;
pub(super) use self::validation::is_valid_firmware_inventory_component;
pub(crate) use self::validation::is_valid_identifier;

#[cfg(test)]
pub(crate) use self::attestation::SwitchSpdmAttestationEvidence;
pub(crate) use self::attestation::{SpdmAttestationChallenge, SwitchSpdmComponentResult};

pub use self::cluster::grpc_port_for_app;
pub use self::system_image::{
    NVOS_PARTITION_1_ID, NVOS_PARTITION_2_ID, NvosInstallationState, SwitchSystemImageState,
    UnusedPartitionCleanup, describe_install_poll, infer_target_build_id,
    is_http_unauthorized_error, is_install_handoff_to_reboot, is_install_poll_success,
    is_install_progress_state, is_install_reboot_transition_state, is_retryable_install_poll_error,
    is_retryable_nvue_transport_error, is_retryable_steady_state_error, is_uninstall_poll_success,
    normalize_system_image_state, plan_unused_partition_cleanup, system_image_listing_contains,
};

use std::collections::HashMap;
#[cfg(test)]
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use nvue_client::SharedClient as SharedNvueClient;
use nvue_client::system::SystemPowerCycleRequest;
#[cfg(test)]
use nvue_client::{
    Client as NvueClient, ClientConfig as NvueConnectConfig, ClientCredentials as NvueCredentials,
    ClientEndpoint as NvueEndpoint,
};
use secrecy::{ExposeSecret, SecretString};

#[cfg(test)]
use redfish_client::BmcCredentials;

#[cfg(test)]
use self::cluster::SDN_FACTORY_RESET_UNCONFIGURED_CONFIRMATION_POLLS;
#[cfg(test)]
use self::firmware::{contains_reboot_hint, extract_action_issue_message, indicates_noop};
use self::nvue::{build_nvue_api, build_nvue_connect_config, extract_job_id};
use self::power::switch_redfish_reset_type;
#[cfg(test)]
use self::validation::{
    firmware_inventory_endpoint_component, is_valid_component, is_valid_firmware_filename,
    is_valid_system_username,
};
use crate::config::WorkflowTimings;
use crate::domain::log_collection::LogCollectionAttempt;
use crate::domain::node::*;
use crate::domain::rack::{Endpoint, EndpointConfig, EndpointCredentials, NodeConfig};
use crate::nodes::nvfwupd_adapter;
use crate::transport::http_client::HttpClient;
use crate::transport::redfish_client::{
    RedfishClient, ResetType as RedfishResetType, redfish_client_from_endpoint_config,
};
#[cfg(test)]
use crate::utilities::error::ErrorCode;
use crate::utilities::error::{Result, RmsError};

#[cfg(test)]
type SshExecForTest = dyn Fn(&str) -> Result<String> + Send + Sync;

#[cfg(test)]
type ScpUploadForTest = dyn Fn(&str, &str) -> Result<()> + Send + Sync;

#[cfg(test)]
type SshPasswordRecoveryForTest = dyn Fn(&str, &str) -> Result<()> + Send + Sync;

// ═══════════════════════════════════════════════════════════════════
//  NVIDIA GB200 switch node (NVUE REST + SSH/SFTP)
// ═══════════════════════════════════════════════════════════════════

/// Concrete node for NVIDIA reference GB200 network switches (NVUE REST + SSH/SFTP).
///
/// Power:     BMC Redfish when available; NVUE PowerCycle fallback on GB200/GB300
/// Firmware:  SFTP push then NVUE install, poll via /nvue_v1/action/{id}
/// Activate:  NVUE power cycle
///
/// Credentials are stored at construction time. One shared NVUE client is
/// kept for REST calls; SshClient instances are created on demand
/// for each SFTP transfer or SSH command.
pub struct SwitchGb200Nvidia {
    id: String,
    rack_id: String,
    node_type: NodeType,
    bmc_endpoint: Option<EndpointConfig>,
    host_endpoint: Option<EndpointConfig>,
    expected_inventory: Option<ExpectedInventoryPolicy>,
    nvue: Option<SharedNvueClient>,
    redfish: Option<RedfishClient>,
    nvue_capabilities: tokio::sync::OnceCell<crate::nodes::nvos::GnmiClientCa>,

    // Serializes full node operations across shared NVUE, Redfish, and
    // NVFWUPD clients. The guard intentionally spans awaited protocol calls.
    pub(crate) op_lock: tokio::sync::Mutex<()>,

    // Longest RMS waits for NVOS to confirm a replacement password. This is
    // always the `WorkflowTimings` default until configuration is wired to
    // switch nodes, so `[workflows] password_recovery_timeout_seconds` does not
    // apply yet.
    password_recovery_timeout: Duration,

    #[cfg(test)]
    pub(crate) factory_default_probe_for_test: Option<Arc<dyn Fn() -> Result<bool> + Send + Sync>>,

    #[cfg(test)]
    pub(crate) ssh_exec_for_test: Option<Arc<SshExecForTest>>,

    #[cfg(test)]
    pub(crate) scp_upload_for_test: Option<Arc<ScpUploadForTest>>,

    #[cfg(test)]
    ssh_password_recovery_for_test: Option<Arc<SshPasswordRecoveryForTest>>,
}

fn redfish_from_endpoint(endpoint: &EndpointConfig) -> Result<Option<RedfishClient>> {
    let Some(credentials) = endpoint.credentials.as_ref() else {
        return Ok(None);
    };

    if endpoint.endpoint.ip_address.is_empty()
        || endpoint.endpoint.port == 0
        || !credentials.has_auth_material()
    {
        return Ok(None);
    }

    redfish_client_from_endpoint_config(endpoint).map(Some)
}

impl SwitchGb200Nvidia {
    /// Stable configuration name for the NVIDIA GB200 switch.
    pub const TYPE: &'static str = NodeType::SwitchGb200Nvidia.as_str();

    /// Node identifier (inherent accessor — use this instead of the private `id` field).
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// Discover this switch's gNMI capabilities once and reuse the answers.
    ///
    /// Does not probe NVBridge; a secondary-node 5xx cannot fail this path.
    pub(crate) async fn initialize_nvue_capabilities(
        &self,
    ) -> Result<crate::nodes::nvos::GnmiClientCa> {
        self.nvue_capabilities
            .get_or_try_init(|| async { crate::nodes::nvos::GnmiClientCa::discover(self).await })
            .await
            .copied()
    }

    pub(crate) fn rack_id(&self) -> &str {
        &self.rack_id
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        id: String,
        rack_id: String,
        host: String,
        port: u16,
        username: &str,
        password: &str,
        mac_address: String,
        host_mac_address: String,
        host_ip_address: String,
        host_name: String,
        dangerously_accept_invalid_certs: bool,
    ) -> Result<Self> {
        if host_ip_address.is_empty() {
            return Err(RmsError::invalid_argument(
                "host_ip_address is required for switch nodes",
            ));
        }

        let host_name = if host_name.is_empty() {
            None
        } else {
            Some(host_name)
        };
        let host_endpoint = EndpointConfig::with_credentials(
            Endpoint {
                ip_address: host_ip_address,
                mac_address: host_mac_address,
                port,
                host_name,
            },
            Some(EndpointCredentials::new(username, password)),
            dangerously_accept_invalid_certs,
        );
        let nvue_config = build_nvue_connect_config(&host_endpoint, username, password)?;
        let nvue = build_nvue_api(nvue_config)?;

        Ok(Self {
            id,
            rack_id,
            node_type: NodeType::SwitchGb200Nvidia,
            bmc_endpoint: Some(EndpointConfig::new(Endpoint {
                ip_address: host,
                mac_address,
                port,
                host_name: None,
            })),
            host_endpoint: Some(host_endpoint),
            expected_inventory: None,
            nvue: Some(nvue),
            redfish: None,
            nvue_capabilities: tokio::sync::OnceCell::new(),
            op_lock: tokio::sync::Mutex::new(()),
            password_recovery_timeout: WorkflowTimings::default().password_recovery_timeout,
            #[cfg(test)]
            factory_default_probe_for_test: None,
            #[cfg(test)]
            ssh_exec_for_test: None,
            #[cfg(test)]
            scp_upload_for_test: None,
            #[cfg(test)]
            ssh_password_recovery_for_test: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_redfish_power(
        id: String,
        rack_id: String,
        bmc_host: String,
        bmc_port: u16,
        username: &str,
        password: &str,
        mac_address: String,
        dangerously_accept_invalid_certs: bool,
    ) -> Result<Self> {
        let bmc_endpoint = EndpointConfig::with_credentials(
            Endpoint {
                ip_address: bmc_host,
                mac_address,
                port: bmc_port,
                host_name: None,
            },
            Some(EndpointCredentials::new(username, password)),
            dangerously_accept_invalid_certs,
        );

        let redfish = Some(redfish_client_from_endpoint_config(&bmc_endpoint)?);

        Ok(Self {
            id,
            rack_id,
            node_type: NodeType::SwitchGb200Nvidia,
            redfish,
            bmc_endpoint: Some(bmc_endpoint),
            host_endpoint: None,
            expected_inventory: None,
            nvue: None,
            nvue_capabilities: tokio::sync::OnceCell::new(),
            op_lock: tokio::sync::Mutex::new(()),
            password_recovery_timeout: WorkflowTimings::default().password_recovery_timeout,
            #[cfg(test)]
            factory_default_probe_for_test: None,
            #[cfg(test)]
            ssh_exec_for_test: None,
            #[cfg(test)]
            scp_upload_for_test: None,
            #[cfg(test)]
            ssh_password_recovery_for_test: None,
        })
    }

    pub fn from_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        if !matches!(
            config.node_type,
            NodeType::SwitchGb200Nvidia | NodeType::SwitchGb300Nvidia
        ) {
            return Err(RmsError::unimplemented(
                "create_node",
                config.node_type.as_str(),
            ));
        }
        Self::from_shared_config(config, rack_id)
    }

    /// Construct shared transports without changing the caller's node identity.
    /// VR policy is provided by `SwitchVrnvl72Nvidia`, not this shared implementation.
    pub(super) fn from_shared_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        if config.node_type.kind() != NodeKind::Switch {
            return Err(RmsError::unimplemented(
                "create_node",
                config.node_type.as_str(),
            ));
        }

        // Host/NVUE traffic must use host_endpoint. BMC-only switches can still
        // be created for BMC Redfish power, but they must not bind the NVUE REST
        // client to the BMC endpoint because that sends host operations to the
        // wrong management plane.
        let nvue = if let Some(host_endpoint) = config.host_endpoint.as_ref() {
            if host_endpoint.endpoint.ip_address.is_empty() {
                return Err(RmsError::invalid_argument(
                    "host_ip_address is required for switch nodes",
                ));
            }

            let (username, password) = host_endpoint
                .credentials
                .as_ref()
                .and_then(EndpointCredentials::user_pass)
                .unwrap_or_default();
            let nvue_config = build_nvue_connect_config(host_endpoint, username, password)?;
            Some(build_nvue_api(nvue_config)?)
        } else {
            let Some(bmc_endpoint) = config.bmc_endpoint.as_ref() else {
                return Err(RmsError::invalid_argument(
                    "bmc_endpoint is required when host_endpoint is not set for switch nodes",
                ));
            };

            if bmc_endpoint.endpoint.ip_address.is_empty() {
                return Err(RmsError::invalid_argument(
                    "bmc_ip_address is required for BMC-only switch nodes",
                ));
            }

            if bmc_endpoint.endpoint.mac_address.is_empty() {
                return Err(RmsError::invalid_argument(
                    "bmc_mac_address is required for BMC-only switch nodes",
                ));
            }

            None
        };

        // Power traffic is separate from host/NVUE traffic. When valid BMC
        // details and BMC credentials exist, create a Redfish client with the
        // BMC endpoint auth. This prevents host/NVUE credentials from being
        // accidentally reused for BMC power when both endpoints are present.
        let redfish = config
            .bmc_endpoint
            .as_ref()
            .map(redfish_from_endpoint)
            .transpose()?
            .flatten();

        Ok(Self {
            id: config.id.clone(),
            rack_id: rack_id.to_owned(),
            node_type: config.node_type,
            bmc_endpoint: config.bmc_endpoint.clone(),
            host_endpoint: config.host_endpoint.clone(),
            expected_inventory: config.expected_inventory.clone(),
            nvue,
            redfish,
            nvue_capabilities: tokio::sync::OnceCell::new(),
            op_lock: tokio::sync::Mutex::new(()),
            password_recovery_timeout: WorkflowTimings::default().password_recovery_timeout,
            #[cfg(test)]
            factory_default_probe_for_test: None,
            #[cfg(test)]
            ssh_exec_for_test: None,
            #[cfg(test)]
            scp_upload_for_test: None,
            #[cfg(test)]
            ssh_password_recovery_for_test: None,
        })
    }

    /// Run the common NVUE upload/install workflow with the node's inventory source.
    pub(super) async fn update_firmware_with_workflow(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
        options: FirmwareUpdateOptions,
        workflow: nvfwupd::workflow_api::WorkflowContext,
    ) -> Result<FirmwareUpdateOutcome> {
        let _op_guard = self.op_lock.lock().await;
        let host_endpoint = self.require_host_endpoint()?;

        tracing::info!(
            node = %self.id,
            host = %host_endpoint.ip_address,
            component = %target.component,
            file = %target.firmware_file,
            force_update,
            "update_firmware via NVFWUPD"
        );
        let request = nvfwupd_adapter::to_update_request(target, force_update, options);
        let expected_inventory = self
            .expected_inventory_policy()
            .map(|policy| policy.ap_names.as_ref().to_vec());
        let outcome = workflow
            .update_firmware_with_expected_inventory(
                self.nvfwupd_target_config()?,
                request,
                expected_inventory,
            )
            .await
            .map_err(nvfwupd_adapter::map_error)?;

        Ok(nvfwupd_adapter::map_outcome(outcome))
    }

    fn require_host_endpoint(&self) -> Result<&Endpoint> {
        self.host_endpoint
            .as_ref()
            .map(|endpoint| &endpoint.endpoint)
            .ok_or_else(|| {
                RmsError::failed_precondition(
                    "switch host endpoint is required for NVUE/NVOS operations",
                )
            })
    }

    pub(super) fn bmc_connection(&self) -> Option<(&EndpointConfig, &RedfishClient)> {
        self.bmc_endpoint.as_ref().zip(self.redfish.as_ref())
    }

    fn require_host_credentials(&self) -> Result<(&str, &SecretString)> {
        self.host_endpoint
            .as_ref()
            .and_then(|endpoint| endpoint.credentials.as_ref())
            .and_then(EndpointCredentials::user_pass_secret)
            .ok_or_else(|| {
                RmsError::failed_precondition(
                    "switch host credentials are required for NVUE/NVOS operations",
                )
            })
    }

    pub(crate) fn host_credentials(&self) -> Result<(&str, &str)> {
        let (username, password) = self.require_host_credentials()?;
        Ok((username, password.expose_secret()))
    }
}

#[async_trait]
impl crate::nodes::nvos::NvosHost for SwitchGb200Nvidia {
    async fn gnmi_mtls_resource_present(&self) -> Result<bool> {
        Ok(self.get_gnmi_server_mtls_if_present().await?.is_some())
    }

    async fn secondary_cluster_node_present(&self) -> Result<bool> {
        self.cluster_node_secondary_is_present().await
    }
}

// ── Node trait implementation ───────────────────────────────────────

#[async_trait]
impl Node for SwitchGb200Nvidia {
    fn id(&self) -> &str {
        SwitchGb200Nvidia::id(self)
    }

    fn rack_id(&self) -> &str {
        SwitchGb200Nvidia::rack_id(self)
    }

    fn node_type(&self) -> NodeType {
        self.node_type
    }

    fn get_info(&self) -> HashMap<String, String> {
        let mut info = HashMap::from([("type".to_owned(), self.node_type.as_str().to_owned())]);
        if let Some(endpoint) = &self.bmc_endpoint {
            info.insert("host".to_owned(), endpoint.endpoint.ip_address.clone());
            info.insert("port".to_owned(), endpoint.endpoint.port.to_string());
            info.insert(
                "macAddress".to_owned(),
                endpoint.endpoint.mac_address.clone(),
            );
        }

        if let Some(endpoint) = &self.host_endpoint {
            if !endpoint.endpoint.mac_address.is_empty() {
                info.insert(
                    "hostMac_0".to_owned(),
                    endpoint.endpoint.mac_address.clone(),
                );
            }

            info.insert("hostIp_0".to_owned(), endpoint.endpoint.ip_address.clone());
        }

        info
    }

    fn expected_inventory_policy(&self) -> Option<&ExpectedInventoryPolicy> {
        self.expected_inventory.as_ref()
    }

    async fn collect_logs(&self, collector: &dyn LogCollector) -> LogCollectionAttempt {
        collector
            .collect(self.node_type(), self.bmc_endpoint.as_ref())
            .await
    }

    async fn get_power_state(&self) -> Result<PowerState> {
        let _op_guard = self.op_lock.lock().await;

        if let Some(redfish) = &self.redfish {
            tracing::debug!(node = %self.id, "get_power_state via BMC Redfish");

            return match redfish.computer_system_power_state("System_0").await {
                Ok(state) => Ok(state.into()),
                Err(error) => {
                    tracing::warn!(
                        node = %self.id,
                        error = %error,
                        "get_power_state: BMC Redfish status unavailable; returning Unknown"
                    );

                    Ok(PowerState::Unknown)
                }
            };
        }

        let host = self
            .host_endpoint
            .as_ref()
            .map(|endpoint| endpoint.endpoint.ip_address.as_str())
            .unwrap_or_default();

        tracing::debug!(node = %self.id, host, "get_power_state via NVOS fallback");
        match self
            .nvue_http_get("/nvue_v1/system", HttpClient::DEFAULT_TIMEOUT)
            .await
        {
            Ok(_) => Ok(PowerState::On),
            Err(e) => {
                tracing::warn!(
                    node = %self.id,
                    host,
                    error_code = ?e.code,
                    error_msg = %e.message,
                    "get_power_state: NVOS status unavailable; returning Unknown"
                );
                Ok(PowerState::Unknown)
            }
        }
    }

    /// Prefer BMC power actions; only an ordinary power cycle may fall back to NVUE.
    /// Auxiliary cycles always require the BMC's OEM auxiliary-reset action.
    async fn set_power_state(&self, op: PowerOp, _target: PowerTargetType) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        tracing::info!(node = %self.id, ?op, "set_power_state");

        if let Some(redfish) = &self.redfish {
            if op == PowerOp::AuxPowerCycle {
                // The legacy bmc_aux_powercycle recovery helper uses System.Reset;
                // this explicit API operation must invoke the actual OEM aux reset.
                redfish.aux_power_cycle(None).await?;
                return Ok(());
            }
            let reset_type = switch_redfish_reset_type(op)?;

            redfish
                .reset_computer_system("System_0", reset_type)
                .await?;

            return Ok(());
        }

        if op != PowerOp::PowerCycle {
            return Err(RmsError::invalid_argument(
                "switch nodes require BMC Redfish power details for non-PowerCycle operations",
            ));
        }

        let payload =
            serde_json::to_value(SystemPowerCycleRequest::new(true)).map_err(|error| {
                RmsError::internal(format!("failed to serialize power-cycle request: {error}"))
            })?;

        self.nvue_http_post("/nvue_v1/system", &payload, HttpClient::DEFAULT_TIMEOUT)
            .await?;
        Ok(())
    }

    async fn get_firmware_inventory(&self) -> Result<Vec<FirmwareInfo>> {
        let _op_guard = self.op_lock.lock().await;
        tracing::debug!(node = %self.id, "get_firmware_inventory via NVFWUPD");

        let (workflow, target) = (self.nvfwupd_workflow()?, self.nvfwupd_target_config()?);
        let inventory = workflow
            .get_firmware_inventory(target)
            .await
            .map_err(nvfwupd_adapter::map_error)?;

        Ok(inventory
            .into_iter()
            .map(nvfwupd_adapter::to_firmware_info)
            .collect())
    }

    async fn compare_firmware_packages(
        &self,
        firmware_files: &[String],
    ) -> Result<crate::domain::node::FirmwareVersionCheckSummary> {
        let _op_guard = self.op_lock.lock().await;
        let summary = self
            .nvfwupd_workflow()?
            .verify_firmware_versions(
                self.nvfwupd_target_config()?,
                nvfwupd::workflow::FirmwareVersionCheckRequest {
                    firmware_files: firmware_files.to_vec(),
                },
            )
            .await
            .map_err(nvfwupd_adapter::map_error)?;
        Ok(nvfwupd_adapter::map_version_check_summary(summary))
    }

    async fn compare_firmware_metadata(
        &self,
        metadata: &[crate::domain::node::FirmwareVersionMetadata],
    ) -> Result<Vec<crate::domain::node::FirmwareMetadataComparison>> {
        let _op_guard = self.op_lock.lock().await;
        self.nvfwupd_workflow()?
            .compare_firmware_metadata(self.nvfwupd_target_config()?, metadata)
            .await
            .map_err(nvfwupd_adapter::map_error)
    }

    async fn verify_firmware_package_versions(
        &self,
        targets: &[FirmwareTarget],
    ) -> Result<FirmwareVersionCheckSummary> {
        let _op_guard = self.op_lock.lock().await;
        tracing::info!(
            node = %self.id,
            "verify_firmware_package_versions via NVFWUPD"
        );
        let targets = nvfwupd_adapter::to_version_check_targets(targets);
        let (workflow, target) = (self.nvfwupd_workflow()?, self.nvfwupd_target_config()?);
        let summary = workflow
            .verify_firmware_target_versions(target, targets)
            .await
            .map_err(nvfwupd_adapter::map_error)?;
        Ok(nvfwupd_adapter::map_version_check_summary(summary))
    }

    async fn update_firmware(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
        options: FirmwareUpdateOptions,
    ) -> Result<FirmwareUpdateOutcome> {
        self.update_firmware_with_workflow(target, force_update, options, self.nvfwupd_workflow()?)
            .await
    }

    async fn poll_firmware_task(&self, task_id: &str) -> Result<FirmwareTaskStatus> {
        let _op_guard = self.op_lock.lock().await;
        tracing::debug!(node = %self.id, task_id, "poll_firmware_task via legacy NVUE poller");
        self.poll_nvue_action_task(task_id).await
    }

    async fn activate_firmware_with(
        &self,
        request: FirmwareActivationRequest,
    ) -> Result<FirmwareActivationSummary> {
        let _op_guard = self.op_lock.lock().await;
        tracing::info!(node = %self.id, "activate_firmware via NVFWUPD");
        let request = nvfwupd_adapter::to_activation_request(request);
        let (workflow, target) = (self.nvfwupd_workflow()?, self.nvfwupd_target_config()?);
        let summary = workflow
            .activate_firmware(target, request)
            .await
            .map_err(nvfwupd_adapter::map_error)?;

        Ok(nvfwupd_adapter::map_activation_summary(summary))
    }

    async fn activate_firmware(&self) -> Result<()> {
        self.activate_firmware_with(FirmwareActivationRequest {
            mode: FirmwareActivationMode::SwitchPowerCycle,
            cancellation: None,
        })
        .await
        .map(|_| ())
    }

    async fn verify_system_ready(&self) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        self.verify_nvos_ready().await
    }

    /// Returns true if a Redfish client for the BMC is configured.
    fn supports_bmc_aux_powercycle(&self) -> bool {
        self.redfish.is_some()
    }

    /// Power-cycles the switch host (NVOS) through the BMC using the Redfish
    /// `ComputerSystem.Reset` action when the switch host is unreachable via NVOS.
    ///
    /// Requires that a BMC Redfish endpoint is configured for this node.
    async fn bmc_aux_powercycle(&self) -> Result<()> {
        let redfish = self.redfish.as_ref().ok_or_else(|| {
            RmsError::failed_precondition(
                "BMC endpoint is required for aux powercycle on switch nodes",
            )
        })?;

        let _op_guard = self.op_lock.lock().await;
        tracing::info!(node = %self.id, "bmc_aux_powercycle via nv-redfish ComputerSystem.Reset");
        redfish
            .reset_computer_system("System_0", RedfishResetType::PowerCycle)
            .await?;

        Ok(())
    }
}

// ═══════════════════════════════════════════════════════════════════
//  Tests
// ═══════════════════════════════════════════════════════════════════

#[cfg(test)]
impl SwitchGb200Nvidia {
    /// Test-only constructor that creates a Switch instance with a mock HTTP client.
    /// Public so it can be used by other test modules (i.e. switch_image_handlers.rs).
    ///
    /// Note: `host_endpoint.endpoint.ip_address` is set to the full mock URL,
    /// so this constructor only supports testing HTTP-based methods. SSH/SFTP
    /// operations will fail.
    pub fn for_test(base_url: &str) -> Self {
        let host_endpoint = EndpointConfig::with_credentials(
            Endpoint {
                ip_address: base_url.to_owned(),
                mac_address: "00:00:00:00:00:00".to_owned(),
                port: 443,
                host_name: Some("test-host".to_owned()),
            },
            Some(EndpointCredentials::new("test-username", "test-password")),
            true,
        );

        let url = reqwest::Url::parse(base_url).expect("test NVUE URL");

        let config = NvueConnectConfig {
            endpoint: NvueEndpoint::http(
                url.host_str().expect("test NVUE host"),
                url.port_or_known_default().expect("test NVUE port"),
            ),
            credentials: NvueCredentials::new("test-username", "test-password"),
            dangerously_accept_invalid_certs: true,
        };

        let nvue = NvueClient::new(config).expect("test NVUE client");
        Self {
            id: "test-switch".to_owned(),
            rack_id: "test-rack".to_owned(),
            node_type: NodeType::SwitchGb200Nvidia,
            bmc_endpoint: Some(EndpointConfig::new(Endpoint {
                ip_address: "test-host".to_owned(),
                mac_address: "00:00:00:00:00:00".to_owned(),
                port: 443,
                host_name: None,
            })),
            host_endpoint: Some(host_endpoint),
            expected_inventory: None,
            nvue: Some(nvue),
            redfish: None,
            nvue_capabilities: tokio::sync::OnceCell::new(),
            op_lock: tokio::sync::Mutex::new(()),
            password_recovery_timeout: WorkflowTimings::default().password_recovery_timeout,
            #[cfg(test)]
            factory_default_probe_for_test: None,
            #[cfg(test)]
            ssh_exec_for_test: None,
            #[cfg(test)]
            scp_upload_for_test: None,
            #[cfg(test)]
            ssh_password_recovery_for_test: None,
        }
    }

    /// Select the switch-specific policy while retaining mock transports.
    pub(crate) fn with_node_type_for_test(mut self, node_type: NodeType) -> Self {
        self.node_type = node_type;
        self
    }

    /// Replace test host credentials and rebuild the embedded NVUE mock client.
    pub fn with_host_credentials_for_test(mut self, username: &str, password: &str) -> Self {
        let host_endpoint = self
            .host_endpoint
            .as_mut()
            .expect("test switch has host endpoint");

        host_endpoint.credentials = Some(EndpointCredentials::new(username, password));

        let url = reqwest::Url::parse(&host_endpoint.endpoint.ip_address).expect("test NVUE URL");

        let config = NvueConnectConfig {
            endpoint: NvueEndpoint::http(
                url.host_str().expect("test NVUE host"),
                url.port_or_known_default().expect("test NVUE port"),
            ),
            credentials: NvueCredentials::new(username, password),
            dangerously_accept_invalid_certs: true,
        };

        self.nvue = Some(NvueClient::new(config).expect("test NVUE client"));
        self
    }

    /// Clears the BMC endpoint so the node represents a switch that has no BMC
    /// endpoint configured. Use this in tests that exercise the "no BMC
    /// endpoint" code paths (e.g. `bmc_aux_powercycle` returning
    /// `FailedPrecondition`).
    pub fn without_bmc_endpoint_for_test(mut self) -> Self {
        self.bmc_endpoint = None;
        self.redfish = None;
        self
    }

    pub fn with_redfish_for_test(mut self, base_url: &str) -> Self {
        self.bmc_endpoint = Some(EndpointConfig::with_credentials(
            Endpoint {
                ip_address: base_url.to_owned(),
                mac_address: "00:00:00:00:00:00".to_owned(),
                port: 443,
                host_name: None,
            },
            Some(EndpointCredentials::new(
                "test-bmc-username",
                "test-bmc-password",
            )),
            true,
        ));

        let url = reqwest::Url::parse(base_url).expect("test BMC URL");

        self.redfish = Some(
            RedfishClient::new(
                url.host_str().expect("test BMC host"),
                url.port_or_known_default().expect("test BMC port"),
                BmcCredentials::username_password(
                    "test-bmc-username".to_owned(),
                    Some("test-bmc-password".to_owned()),
                ),
                true,
                url.scheme() == "https",
            )
            .expect("test Redfish client"),
        );

        self
    }

    pub(super) fn without_host_endpoint_for_test(mut self) -> Self {
        self.host_endpoint = None;
        self.nvue = None;
        self
    }

    pub fn with_ssh_exec_for_test(
        mut self,
        exec: impl Fn(&str) -> Result<String> + Send + Sync + 'static,
    ) -> Self {
        self.ssh_exec_for_test = Some(Arc::new(exec));
        self
    }

    pub fn with_scp_upload_for_test(
        mut self,
        upload: impl Fn(&str, &str) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.scp_upload_for_test = Some(Arc::new(upload));
        self
    }

    pub fn with_ssh_password_recovery_for_test(
        mut self,
        recover: impl Fn(&str, &str) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.ssh_password_recovery_for_test = Some(Arc::new(recover));
        self
    }
}

#[cfg(test)]
mod tests;
