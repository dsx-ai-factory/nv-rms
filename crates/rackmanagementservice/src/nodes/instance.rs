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

use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;

use crate::domain::log_collection::LogCollectionAttempt;
use crate::domain::node::{
    ExpectedInventoryPolicy, FirmwareActivationRequest, FirmwareActivationSummary, FirmwareInfo,
    FirmwareTarget, FirmwareTaskCleanup, FirmwareTaskStatus, FirmwareUpdateOptions,
    FirmwareUpdateOutcome, FirmwareVersionCheckSummary, LogCollector, Node, NodeKind, NodeType,
    PowerOp, PowerState, PowerTargetType, Recoverable,
};
use crate::domain::rack::NodeConfig;
use crate::domain::redfish_path::RedfishPath;
use crate::nodes::compute_gb200_dell::DellGb200Compute;
use crate::nodes::compute_gb200_nvidia::NvidiaGb200Compute;
use crate::nodes::compute_gb200_wiwynn::WiwynnGb200Compute;
use crate::nodes::compute_gb300_lenovo::LenovoGb300Compute;
use crate::nodes::compute_gb300_nvidia::NvidiaGb300Compute;
use crate::nodes::compute_gb300_supermicro::SupermicroGb300Compute;
use crate::nodes::compute_lp30_nvidia::NvidiaLp30Compute;
use crate::nodes::compute_vrnvl72_nvidia::NvidiaVrnvl72Compute;
use crate::nodes::powershelf_gb200_delta::PowershelfGb200Delta;
use crate::nodes::powershelf_gb200_liteon::PowershelfGb200Liteon;
use crate::nodes::powershelf_gb300_delta::PowershelfGb300Delta;
use crate::nodes::powershelf_gb300_liteon::PowershelfGb300Liteon;
use crate::nodes::powershelf_vrnvl72_delta::PowershelfVrnvl72Delta;
use crate::nodes::powershelf_vrnvl72_liteon::PowershelfVrnvl72Liteon;
use crate::nodes::switch_gb200_nvidia::{ScaleUpLinkChange, SwitchGb200Nvidia};
use crate::nodes::switch_gb300_nvidia::SwitchGb300Nvidia;
use crate::nodes::switch_vrnvl72_nvidia::SwitchVrnvl72Nvidia;
use crate::transport::redfish_client::NvidiaMnnvlinkTopology;
use crate::utilities::error::{Result, RmsError};

macro_rules! match_node_instance {
    ($self:expr, $node:ident => $body:expr) => {
        match $self {
            NodeInstance::ComputeGb200Nvidia($node) => $body,
            NodeInstance::ComputeGb200Wiwynn($node) => $body,
            NodeInstance::ComputeGb200Dell($node) => $body,
            NodeInstance::PowershelfGb200Liteon($node) => $body,
            NodeInstance::SwitchGb200Nvidia($node) => $body,
            NodeInstance::PowershelfGb200Delta($node) => $body,
            NodeInstance::ComputeGb300Nvidia($node) => $body,
            NodeInstance::SwitchGb300Nvidia($node) => $body,
            NodeInstance::PowershelfGb300Liteon($node) => $body,
            NodeInstance::PowershelfGb300Delta($node) => $body,
            NodeInstance::ComputeGb300Lenovo($node) => $body,
            NodeInstance::ComputeGb300Supermicro($node) => $body,
            NodeInstance::ComputeVrnvl72Nvidia($node) => $body,
            NodeInstance::ComputeLp30Nvidia($node) => $body,
            NodeInstance::SwitchVrnvl72Nvidia($node) => $body,
            NodeInstance::PowershelfVrnvl72Liteon($node) => $body,
            NodeInstance::PowershelfVrnvl72Delta($node) => $body,
            #[cfg(test)]
            NodeInstance::Test($node) => $body,
        }
    };
}

/// Switch firmware capability used by inventory-backed switch firmware RPCs.
#[async_trait]
pub(crate) trait SwitchFirmwareManagement: Node {
    async fn list_firmware(&self, component: &str, list_files: bool) -> Result<Value>;
    async fn push_firmware_file(
        &self,
        local_file_path: &str,
        component: &str,
        filename: &str,
    ) -> Result<()>;

    async fn list_system_images(&self) -> Result<Value>;
}

/// Administrative interface state from independent NVUE configuration views.
#[derive(Clone, Debug)]
pub(crate) struct ScaleUpLinkSnapshot {
    /// Effective administrative state including device defaults.
    pub(crate) effective: nvue_client::interface::InterfaceCollection,

    /// Explicit currently applied overrides.
    pub(crate) applied: nvue_client::interface::InterfaceCollection,

    /// Explicit overrides saved for the next startup.
    pub(crate) startup: nvue_client::interface::InterfaceCollection,
}

/// Switch scale-up fabric capability used by request-scoped ScaleUp RPCs.
#[async_trait]
pub(crate) trait SwitchScaleUpManagement: Node {
    /// Returns the shared NVUE client when host management is available.
    fn nvue_client(&self) -> Option<&nvue_client::SharedClient>;

    fn as_switch_gb200(&self) -> Option<&SwitchGb200Nvidia> {
        None
    }

    async fn set_cluster_state(&self, enabled: bool) -> Result<()>;
    async fn get_cluster_state(&self) -> Result<Value>;

    /// Persists cluster disable and verifies controller shutdown before link changes.
    /// Unsupported node types return an explicit capability error.
    async fn stop_cluster_controller(&self) -> Result<()> {
        Err(RmsError::unimplemented(
            "stop_cluster_controller",
            self.node_type(),
        ))
    }

    /// Reconciles administrative link configuration on supported switches.
    async fn set_scale_up_link_config(&self, _changes: &[ScaleUpLinkChange]) -> Result<()> {
        Err(RmsError::unimplemented(
            "set_scale_up_link_config",
            self.node_type(),
        ))
    }

    /// Reads effective, applied, and startup state for saved-target verification.
    async fn get_scale_up_link_snapshot(&self) -> Result<ScaleUpLinkSnapshot> {
        Err(RmsError::unimplemented(
            "get_scale_up_link_snapshot",
            self.node_type(),
        ))
    }

    async fn nvue_hello(&self) -> Result<()>;
    async fn get_cluster_apps_status(&self, app_name: &str) -> Result<Value>;
    async fn enable_grpc_for_external_clients(
        &self,
        app_name: &str,
        enabled: bool,
    ) -> Result<Value>;
    async fn gnmi_service(&self, enabled: bool) -> Result<Value>;
    async fn check_grpc_status(&self, app_name: &str, target_switch: &str) -> Result<Value>;
    async fn restart_cluster_app(&self, app_name: &str) -> Result<()>;
    /// Starts a stopped cluster app without stopping it first.
    async fn start_cluster_app(&self, app_name: &str) -> Result<()>;
    async fn reset_sdn_factory_default(&self) -> Result<String>;
}

#[async_trait]
trait SwitchDeviceInfo: Node {
    async fn get_chassis_location_info(&self) -> Result<Value>;
}

/// Closed set of concrete node implementations supported by RMS.
///
/// `NodeType` is the identity source, and this enum is the corresponding
/// concrete runtime value. Hardware profiles may configure these
/// implementations but never replace type-directed construction or platform
/// behavior.
pub enum NodeInstance {
    ComputeGb200Nvidia(Box<NvidiaGb200Compute>),
    ComputeGb200Wiwynn(Box<WiwynnGb200Compute>),
    ComputeGb200Dell(Box<DellGb200Compute>),
    PowershelfGb200Liteon(Box<PowershelfGb200Liteon>),
    SwitchGb200Nvidia(Box<SwitchGb200Nvidia>),
    PowershelfGb200Delta(Box<PowershelfGb200Delta>),
    ComputeGb300Nvidia(Box<NvidiaGb300Compute>),
    SwitchGb300Nvidia(Box<SwitchGb300Nvidia>),
    PowershelfGb300Liteon(Box<PowershelfGb300Liteon>),
    PowershelfGb300Delta(Box<PowershelfGb300Delta>),
    ComputeGb300Lenovo(Box<LenovoGb300Compute>),
    ComputeGb300Supermicro(Box<SupermicroGb300Compute>),
    ComputeVrnvl72Nvidia(Box<NvidiaVrnvl72Compute>),
    SwitchVrnvl72Nvidia(Box<SwitchVrnvl72Nvidia>),
    PowershelfVrnvl72Liteon(Box<PowershelfVrnvl72Liteon>),
    PowershelfVrnvl72Delta(Box<PowershelfVrnvl72Delta>),
    ComputeLp30Nvidia(Box<NvidiaLp30Compute>),
    #[cfg(test)]
    Test(Box<dyn Node>),
}

impl NodeInstance {
    /// Returns the shared NVOS implementation for a supported NVIDIA switch.
    pub(crate) fn require_nvidia_switch(&self) -> Result<&SwitchGb200Nvidia> {
        match self {
            Self::SwitchGb200Nvidia(node) | Self::SwitchGb300Nvidia(node) => Ok(node),
            Self::SwitchVrnvl72Nvidia(node) => Ok(node.shared_switch()),
            _ => Err(RmsError::invalid_argument("node type is not a switch")),
        }
    }

    /// Wrap a test node so rack/handler tests can exercise orchestration
    /// behavior without constructing a real hardware client.
    #[cfg(test)]
    pub(crate) fn from_test_node(node: impl Node + 'static) -> Self {
        Self::Test(Box::new(node))
    }

    /// Build the concrete node implementation selected by `config.node_type`.
    ///
    /// This is the only place that maps the canonical [`NodeType`] identity to
    /// a runtime node value. Profile-derived runtime parameters are carried by
    /// [`NodeConfig`] and consumed by the selected concrete implementation.
    pub fn from_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        if config.recovery.is_some() && !config.node_type.has_recovery_flow() {
            return Err(RmsError::invalid_argument(format!(
                "node type {} has no recovery flow; its profile must not carry a recovery table",
                config.node_type
            )));
        }
        match config.node_type {
            NodeType::ComputeGb200Nvidia => NvidiaGb200Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeGb200Nvidia),
            NodeType::ComputeGb200Wiwynn => WiwynnGb200Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeGb200Wiwynn),
            NodeType::ComputeGb200Dell => DellGb200Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeGb200Dell),
            NodeType::PowershelfGb200Liteon => PowershelfGb200Liteon::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::PowershelfGb200Liteon),
            NodeType::SwitchGb200Nvidia => SwitchGb200Nvidia::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::SwitchGb200Nvidia),
            NodeType::PowershelfGb200Delta => PowershelfGb200Delta::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::PowershelfGb200Delta),
            NodeType::ComputeGb300Nvidia => NvidiaGb300Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeGb300Nvidia),
            NodeType::SwitchGb300Nvidia => SwitchGb300Nvidia::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::SwitchGb300Nvidia),
            NodeType::PowershelfGb300Liteon => PowershelfGb300Liteon::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::PowershelfGb300Liteon),
            NodeType::PowershelfGb300Delta => PowershelfGb300Delta::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::PowershelfGb300Delta),
            NodeType::ComputeGb300Lenovo => LenovoGb300Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeGb300Lenovo),
            NodeType::ComputeGb300Supermicro => {
                SupermicroGb300Compute::from_config(config, rack_id)
                    .map(Box::new)
                    .map(Self::ComputeGb300Supermicro)
            }
            NodeType::ComputeVrnvl72Nvidia => NvidiaVrnvl72Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeVrnvl72Nvidia),
            NodeType::ComputeLp30Nvidia => NvidiaLp30Compute::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::ComputeLp30Nvidia),
            NodeType::SwitchVrnvl72Nvidia => SwitchVrnvl72Nvidia::from_config(config, rack_id)
                .map(Box::new)
                .map(Self::SwitchVrnvl72Nvidia),
            NodeType::PowershelfVrnvl72Liteon => {
                PowershelfVrnvl72Liteon::from_config(config, rack_id)
                    .map(Box::new)
                    .map(Self::PowershelfVrnvl72Liteon)
            }
            NodeType::PowershelfVrnvl72Delta => {
                PowershelfVrnvl72Delta::from_config(config, rack_id)
                    .map(Box::new)
                    .map(Self::PowershelfVrnvl72Delta)
            }
        }
    }

    /// Build a shareable node instance for rack inventory or request-local use.
    pub fn create(config: &NodeConfig, rack_id: &str) -> Result<Arc<Self>> {
        Self::from_config(config, rack_id).map(Arc::new)
    }

    /// Build switch scale-up fabric behavior from a switch node config.
    pub(crate) fn create_switch_scale_up(
        config: &NodeConfig,
        rack_id: &str,
    ) -> Result<Box<dyn SwitchScaleUpManagement>> {
        let node_type = config.node_type;
        Self::from_switch_config(config, rack_id)?
            .into_switch_scale_up()
            .ok_or_else(|| {
                RmsError::invalid_argument(format!("node type {node_type} is not a switch"))
            })
    }

    /// Build switch password-management behavior from a switch node config.
    pub(crate) fn create_switch_password(
        config: &NodeConfig,
        rack_id: &str,
    ) -> Result<Box<SwitchGb200Nvidia>> {
        let node_type = config.node_type;
        match Self::from_switch_config(config, rack_id)? {
            Self::SwitchGb200Nvidia(node) | Self::SwitchGb300Nvidia(node) => Ok(node),
            Self::SwitchVrnvl72Nvidia(node) => Ok(Box::new(node.into_shared_switch())),
            _ => Err(RmsError::invalid_argument(format!(
                "node type {node_type} is not a switch"
            ))),
        }
    }

    /// Return switch firmware behavior when this instance is a switch.
    pub(crate) fn as_switch_firmware(&self) -> Option<&dyn SwitchFirmwareManagement> {
        match self {
            Self::SwitchGb200Nvidia(node) => Some(node.as_ref()),
            Self::SwitchGb300Nvidia(node) => Some(node.as_ref()),
            Self::SwitchVrnvl72Nvidia(node) => Some(node.as_ref()),
            #[cfg(test)]
            Self::Test(_) => None,
            _ => None,
        }
    }

    /// Fetch device-info payloads for node types that expose one.
    ///
    /// Compute nodes return MNNVL topology data, switches return chassis
    /// location data, and powershelves return `Ok(None)` because they do not
    /// currently expose this RPC surface.
    pub async fn get_device_info(&self) -> Result<Option<Value>> {
        match self {
            Self::ComputeGb200Nvidia(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeGb200Dell(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeGb200Wiwynn(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeGb300Nvidia(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeGb300Lenovo(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeGb300Supermicro(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeVrnvl72Nvidia(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::ComputeLp30Nvidia(node) => node
                .get_mnnvlink_topology()
                .await
                .and_then(mnnvlink_topology_to_value)
                .map(Some),
            Self::SwitchGb200Nvidia(node) | Self::SwitchGb300Nvidia(node) => {
                let value = SwitchDeviceInfo::get_chassis_location_info(node.as_ref()).await?;

                Ok(Some(value))
            }
            Self::SwitchVrnvl72Nvidia(node) => {
                SwitchDeviceInfo::get_chassis_location_info(node.shared_switch())
                    .await
                    .map(Some)
            }
            Self::PowershelfGb200Liteon(_)
            | Self::PowershelfGb200Delta(_)
            | Self::PowershelfGb300Liteon(_)
            | Self::PowershelfGb300Delta(_)
            | Self::PowershelfVrnvl72Liteon(_)
            | Self::PowershelfVrnvl72Delta(_) => Ok(None),
            #[cfg(test)]
            Self::Test(node) => {
                // Real nodes bound their device-info I/O inside the leaf (after
                // the op-lock); test mocks have no op-lock, so apply the same
                // per-kind backstop here to keep the fan-out timeout paths
                // exercised. A kind with no device-info I/O (powershelf) returns
                // `None` and is awaited unwrapped, mirroring production.
                match crate::domain::node::device_info_fetch_timeout(node.node_type()) {
                    Some(timeout) => tokio::time::timeout(timeout, node.get_device_info())
                        .await
                        .map_err(|_elapsed| {
                            RmsError::internal(format!(
                                "device-info read exceeded {}s deadline",
                                timeout.as_secs()
                            ))
                        })?,
                    None => node.get_device_info().await,
                }
            }
        }
    }

    /// Return the shared NVUE client for a host-backed switch.
    pub(crate) fn nvue_client(&self) -> Option<&nvue_client::SharedClient> {
        match self {
            Self::SwitchGb200Nvidia(node) | Self::SwitchGb300Nvidia(node) => {
                node.optional_nvue_client()
            }
            Self::SwitchVrnvl72Nvidia(node) => node.shared_switch().optional_nvue_client(),
            _ => None,
        }
    }

    fn from_switch_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        let node_type = config.node_type;
        if node_type.kind() != NodeKind::Switch {
            return Err(RmsError::invalid_argument(format!(
                "node type {node_type} is not a switch"
            )));
        }

        Self::from_config(config, rack_id)
    }

    fn into_switch_scale_up(self) -> Option<Box<dyn SwitchScaleUpManagement>> {
        match self {
            Self::SwitchGb200Nvidia(node) => Some(node),
            Self::SwitchGb300Nvidia(node) => Some(node),
            // Fabric operations share NVUE/SSH behavior, not the VR firmware policy.
            Self::SwitchVrnvl72Nvidia(node) => Some(Box::new(node.into_shared_switch())),
            #[cfg(test)]
            Self::Test(_) => None,
            _ => None,
        }
    }
}

fn mnnvlink_topology_to_value(topology: NvidiaMnnvlinkTopology) -> Result<Value> {
    serde_json::to_value(topology)
        .map_err(|error| RmsError::internal(format!("serialize MNNVLinkTopology: {error}")))
}

#[async_trait]
impl SwitchFirmwareManagement for SwitchGb200Nvidia {
    async fn list_firmware(&self, component: &str, list_files: bool) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::list_firmware(self, component, list_files).await
    }

    async fn push_firmware_file(
        &self,
        local_file_path: &str,
        component: &str,
        filename: &str,
    ) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::push_firmware_file(self, local_file_path, component, filename).await
    }

    async fn list_system_images(&self) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::list_system_images(self).await
    }
}

#[async_trait]
impl SwitchScaleUpManagement for SwitchGb200Nvidia {
    fn nvue_client(&self) -> Option<&nvue_client::SharedClient> {
        self.optional_nvue_client()
    }

    fn as_switch_gb200(&self) -> Option<&SwitchGb200Nvidia> {
        Some(self)
    }

    async fn set_cluster_state(&self, enabled: bool) -> Result<()> {
        SwitchGb200Nvidia::set_cluster_state(self, enabled).await
    }

    async fn get_cluster_state(&self) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::get_cluster_state(self).await
    }

    async fn stop_cluster_controller(&self) -> Result<()> {
        SwitchGb200Nvidia::stop_cluster_controller(self).await
    }

    async fn set_scale_up_link_config(&self, changes: &[ScaleUpLinkChange]) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::set_scale_up_link_config(self, changes).await
    }

    async fn get_scale_up_link_snapshot(&self) -> Result<ScaleUpLinkSnapshot> {
        let _op_guard = self.op_lock.lock().await;

        Ok(ScaleUpLinkSnapshot {
            effective: SwitchGb200Nvidia::get_scale_up_link_config(self).await?,
            applied: self.get_applied_scale_up_link_config().await?,
            startup: self.get_startup_scale_up_link_config().await?,
        })
    }

    async fn nvue_hello(&self) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        self.verify_nvue_api_hello().await
    }

    async fn get_cluster_apps_status(&self, app_name: &str) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::get_cluster_apps_status(self, app_name).await
    }

    async fn enable_grpc_for_external_clients(
        &self,
        app_name: &str,
        enabled: bool,
    ) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::enable_grpc_for_external_clients(self, app_name, enabled).await
    }

    async fn gnmi_service(&self, enabled: bool) -> Result<Value> {
        // The inherent `gnmi_service` acquires `op_lock` itself (mirroring
        // `set_cluster_state`), so this wrapper must NOT also lock it -- the
        // tokio mutex is not reentrant and a second acquire here deadlocks.
        SwitchGb200Nvidia::gnmi_service(self, enabled).await
    }

    async fn check_grpc_status(&self, app_name: &str, target_switch: &str) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::check_grpc_status(self, app_name, target_switch).await
    }

    async fn restart_cluster_app(&self, app_name: &str) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::restart_cluster_app(self, app_name).await
    }

    async fn start_cluster_app(&self, app_name: &str) -> Result<()> {
        let _op_guard = self.op_lock.lock().await;
        SwitchGb200Nvidia::start_cluster_app(self, app_name).await
    }

    async fn reset_sdn_factory_default(&self) -> Result<String> {
        SwitchGb200Nvidia::reset_sdn_factory_default(self).await
    }
}

#[async_trait]
impl SwitchDeviceInfo for SwitchGb200Nvidia {
    async fn get_chassis_location_info(&self) -> Result<Value> {
        let _op_guard = self.op_lock.lock().await;
        // Bound only the NVUE I/O; the op-lock wait above is intentionally left
        // unbounded so contention with another node operation queues instead of
        // being charged against the device-info deadline.
        let timeout = crate::domain::node::SWITCH_DEVICE_INFO_FETCH_TIMEOUT;
        tokio::time::timeout(timeout, SwitchGb200Nvidia::get_chassis_location_info(self))
            .await
            .map_err(|_elapsed| {
                RmsError::internal(format!(
                    "chassis location read exceeded {}s deadline",
                    timeout.as_secs()
                ))
            })?
    }
}

#[async_trait]
impl Node for NodeInstance {
    fn id(&self) -> &str {
        match_node_instance!(self, node => node.id())
    }

    fn rack_id(&self) -> &str {
        match_node_instance!(self, node => node.rack_id())
    }

    fn node_type(&self) -> NodeType {
        match_node_instance!(self, node => node.node_type())
    }

    fn get_info(&self) -> std::collections::HashMap<String, String> {
        match_node_instance!(self, node => node.get_info())
    }

    fn expected_inventory_policy(&self) -> Option<&ExpectedInventoryPolicy> {
        match_node_instance!(self, node => node.expected_inventory_policy())
    }

    fn recovery(&self) -> Option<&dyn Recoverable> {
        match_node_instance!(self, node => node.recovery())
    }

    fn firmware_task_cleanup(&self) -> Option<&dyn FirmwareTaskCleanup> {
        match_node_instance!(self, node => node.firmware_task_cleanup())
    }

    fn implicit_firmware_inventory(&self, target: &FirmwareTarget) -> Option<RedfishPath> {
        match_node_instance!(self, node => node.implicit_firmware_inventory(target))
    }

    async fn collect_logs(&self, collector: &dyn LogCollector) -> LogCollectionAttempt {
        match_node_instance!(self, node => node.collect_logs(collector).await)
    }

    async fn get_power_state(&self) -> Result<PowerState> {
        match_node_instance!(self, node => node.get_power_state().await)
    }

    async fn set_power_state(&self, op: PowerOp, target: PowerTargetType) -> Result<()> {
        match_node_instance!(self, node => node.set_power_state(op, target).await)
    }

    async fn get_firmware_inventory(&self) -> Result<Vec<FirmwareInfo>> {
        match_node_instance!(self, node => node.get_firmware_inventory().await)
    }

    async fn compare_firmware_metadata(
        &self,
        metadata: &[crate::domain::node::FirmwareVersionMetadata],
    ) -> Result<Vec<crate::domain::node::FirmwareMetadataComparison>> {
        match_node_instance!(self, node => node.compare_firmware_metadata(metadata).await)
    }

    async fn compare_firmware_packages(
        &self,
        firmware_files: &[String],
    ) -> Result<crate::domain::node::FirmwareVersionCheckSummary> {
        match_node_instance!(self, node => node.compare_firmware_packages(firmware_files).await)
    }

    async fn verify_firmware_package_versions(
        &self,
        targets: &[FirmwareTarget],
    ) -> Result<FirmwareVersionCheckSummary> {
        match_node_instance!(self, node => node.verify_firmware_package_versions(targets).await)
    }

    async fn update_firmware(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
        options: FirmwareUpdateOptions,
    ) -> Result<FirmwareUpdateOutcome> {
        match_node_instance!(self, node => node.update_firmware(target, force_update, options).await)
    }

    async fn update_firmware_group(
        &self,
        targets: &[FirmwareTarget],
        force_update: bool,
        options: FirmwareUpdateOptions,
    ) -> Result<FirmwareUpdateOutcome> {
        match_node_instance!(self, node => node.update_firmware_group(targets, force_update, options).await)
    }

    async fn start_firmware_upload(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
    ) -> Result<String> {
        match_node_instance!(self, node => node.start_firmware_upload(target, force_update).await)
    }

    async fn poll_firmware_task(&self, task_id: &str) -> Result<FirmwareTaskStatus> {
        match_node_instance!(self, node => node.poll_firmware_task(task_id).await)
    }

    async fn activate_firmware_with(
        &self,
        request: FirmwareActivationRequest,
    ) -> Result<FirmwareActivationSummary> {
        match_node_instance!(self, node => node.activate_firmware_with(request).await)
    }

    async fn activate_firmware(&self) -> Result<()> {
        match_node_instance!(self, node => node.activate_firmware().await)
    }

    fn supports_bmc_aux_powercycle(&self) -> bool {
        match_node_instance!(self, node => node.supports_bmc_aux_powercycle())
    }

    async fn bmc_aux_powercycle(&self) -> Result<()> {
        match_node_instance!(self, node => node.bmc_aux_powercycle().await)
    }

    async fn verify_management_api_reachable(&self) -> Result<()> {
        match_node_instance!(self, node => node.verify_management_api_reachable().await)
    }

    async fn verify_system_ready(&self) -> Result<()> {
        match_node_instance!(self, node => node.verify_system_ready().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::rack::{Endpoint, EndpointConfig, EndpointCredentials};
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Barrier;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // Pins the enum forwarding: without it the `Node` default answers `Ok(())`
    // and the readiness check silently disappears for every switch.
    #[tokio::test]
    async fn switch_instances_forward_verify_system_ready() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/nvue_v1/system"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "System is ready",
                "health": {"status": "OK"}
            })))
            .mount(&server)
            .await;
        let node = NodeInstance::SwitchVrnvl72Nvidia(Box::new(SwitchVrnvl72Nvidia::for_test(
            &server.uri(),
        )));

        node.verify_system_ready()
            .await
            .expect("switch instances forward the readiness check");
    }

    // Pins the enum forwarding for the NVUE wait: the VR variant probes, so a
    // dropped arm would silently return the `Node` default.
    #[tokio::test]
    async fn vr_switch_instance_forwards_the_management_api_probe() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/nvue_v1/system"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;
        let node = NodeInstance::SwitchVrnvl72Nvidia(Box::new(SwitchVrnvl72Nvidia::for_test(
            &server.uri(),
        )));

        let err = node.verify_management_api_reachable().await.unwrap_err();

        assert_eq!(err.code, crate::utilities::error::ErrorCode::Unavailable);
    }

    struct BmcPowercycleTestNode {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Node for BmcPowercycleTestNode {
        fn id(&self) -> &str {
            "test-node"
        }

        fn rack_id(&self) -> &str {
            "test-rack"
        }

        fn node_type(&self) -> NodeType {
            NodeType::SwitchGb200Nvidia
        }

        fn get_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }

        fn supports_bmc_aux_powercycle(&self) -> bool {
            true
        }

        async fn bmc_aux_powercycle(&self) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn endpoint_config(ip_address: &str, mac_address: &str) -> EndpointConfig {
        EndpointConfig::with_credentials(
            Endpoint {
                ip_address: ip_address.to_owned(),
                mac_address: mac_address.to_owned(),
                port: 443,
                host_name: None,
            },
            Some(EndpointCredentials::new("admin", "password")),
            false,
        )
    }

    #[test]
    fn mnnvlink_topology_boundary_preserves_device_info_shape() {
        let topology = NvidiaMnnvlinkTopology {
            chassis_sn: "1000000000070".to_owned(),
            slot_number: 69,
            tray_index: 103,
        };

        let value = mnnvlink_topology_to_value(topology).unwrap();

        assert_eq!(
            value,
            serde_json::json!({
                "chassis_sn": "1000000000070",
                "slot_number": 69,
                "tray_index": 103,
            })
        );
    }

    #[test]
    fn from_config_rejects_a_recovery_profile_on_a_node_type_without_a_flow() {
        // VR NVL72 builds through the GB200 constructor; the gate must fire
        // before that constructor can parse a GB200-shaped table for it.
        let config = NodeConfig {
            runtime_config: None,
            id: "vr-01".to_owned(),
            node_type: NodeType::ComputeVrnvl72Nvidia,
            bmc_endpoint: Some(endpoint_config("10.0.0.10", "aa:bb:cc:dd:ee:ff")),
            host_endpoint: None,
            expected_inventory: None,
            recovery: Some(
                serde_json::from_value(serde_json::json!({
                    "presence": ["HGX_FW_BMC_0"],
                    "push_then_cycle": ["HGX_FW_FPGA_0"],
                    "push_only": ["HGX_FW_GPU_0"],
                }))
                .unwrap(),
            ),
        };

        let error = NodeInstance::from_config(&config, "rack-01")
            .err()
            .expect("a recovery table on a VR node must be rejected");
        assert!(
            error.message.contains("has no recovery flow"),
            "{}",
            error.message
        );
    }

    #[tokio::test]
    async fn vrnvl72_delta_powershelf_builds_dedicated_variant_without_device_info() {
        let config = NodeConfig {
            id: "ps-01".to_owned(),
            node_type: NodeType::PowershelfVrnvl72Delta,
            bmc_endpoint: Some(endpoint_config("10.0.0.12", "aa:bb:cc:dd:ee:01")),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        };

        let node = NodeInstance::from_config(&config, "rack-01").unwrap();

        assert!(matches!(node, NodeInstance::PowershelfVrnvl72Delta(_)));
        assert_eq!(node.node_type(), NodeType::PowershelfVrnvl72Delta);
        assert_eq!(node.get_info()["type"], "powershelf_vrnvl72_delta");
        assert!(node.get_device_info().await.unwrap().is_none());
    }

    #[test]
    fn create_switch_scale_up_accepts_gb300_switch_type() {
        let config = NodeConfig {
            id: "sw-01".to_owned(),
            node_type: NodeType::SwitchGb300Nvidia,
            bmc_endpoint: None,
            host_endpoint: Some(endpoint_config("10.0.0.11", "11:22:33:44:55:66")),
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        };

        let switch = NodeInstance::create_switch_scale_up(&config, "rack-01").unwrap();

        assert_eq!(switch.node_type(), NodeType::SwitchGb300Nvidia);
    }

    #[test]
    fn create_switch_scale_up_rejects_non_switch_node_type() {
        let config = NodeConfig {
            id: "c-01".to_owned(),
            node_type: NodeType::ComputeGb200Nvidia,
            bmc_endpoint: Some(endpoint_config("10.0.0.10", "aa:bb:cc:dd:ee:ff")),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        };

        let Err(err) = NodeInstance::create_switch_scale_up(&config, "rack-01") else {
            panic!("expected non-switch config to be rejected");
        };

        assert!(err.message.contains("is not a switch"));
    }

    #[test]
    fn profile_parameters_configure_the_concrete_compute_variant() {
        let catalog = crate::config::hardware_profiles::HardwareProfileCatalog::built_in()
            .expect("built-in hardware profiles");
        let config = NodeConfig {
            recovery: None,
            id: "c-01".to_owned(),
            node_type: NodeType::ComputeGb200Nvidia,
            bmc_endpoint: Some(endpoint_config("10.0.0.10", "aa:bb:cc:dd:ee:ff")),
            host_endpoint: None,
            expected_inventory: None,
            runtime_config: catalog.runtime_config_for_request(NodeType::ComputeGb200Nvidia),
        };

        let node = NodeInstance::from_config(&config, "rack-01").expect("GB200 compute node");

        let NodeInstance::ComputeGb200Nvidia(compute) = &node else {
            panic!("GB200 profile must retain the concrete GB200 implementation");
        };
        assert_eq!(node.node_type(), NodeType::ComputeGb200Nvidia);
        assert_eq!(
            compute.nvfwupd_target_config().server_type,
            nvfwupd::workflow::ServerType::GB200
        );
    }

    #[test]
    fn profile_parameters_do_not_replace_vendor_specific_compute_variant() {
        let catalog = crate::config::hardware_profiles::HardwareProfileCatalog::built_in()
            .expect("built-in compute profiles");
        let runtime_config = catalog
            .runtime_config_for_request(NodeType::ComputeGb300Supermicro)
            .expect("active compute runtime configuration");
        let config = NodeConfig {
            recovery: None,
            id: "c-01".to_owned(),
            node_type: NodeType::ComputeGb300Supermicro,
            bmc_endpoint: Some(endpoint_config("10.0.0.10", "aa:bb:cc:dd:ee:ff")),
            host_endpoint: None,
            expected_inventory: None,
            runtime_config: Some(runtime_config),
        };

        let node = NodeInstance::from_config(&config, "rack-01").expect("Supermicro compute node");

        assert!(matches!(&node, NodeInstance::ComputeGb300Supermicro(_)));
        assert_eq!(node.node_type(), NodeType::ComputeGb300Supermicro);
    }

    #[test]
    fn all_builtin_compute_profiles_keep_their_concrete_node_identity() {
        let catalog = crate::config::hardware_profiles::HardwareProfileCatalog::built_in().unwrap();
        for node_type in [
            NodeType::ComputeGb200Nvidia,
            NodeType::ComputeGb200Wiwynn,
            NodeType::ComputeGb200Dell,
            NodeType::ComputeGb300Nvidia,
            NodeType::ComputeGb300Lenovo,
            NodeType::ComputeGb300Supermicro,
            NodeType::ComputeVrnvl72Nvidia,
            NodeType::ComputeLp30Nvidia,
        ] {
            let config = NodeConfig {
                recovery: None,
                id: "compute-01".to_owned(),
                node_type,
                bmc_endpoint: Some(endpoint_config("10.0.0.10", "00:00")),
                host_endpoint: None,
                expected_inventory: None,
                runtime_config: Some(
                    catalog
                        .runtime_config_for_request(node_type)
                        .unwrap_or_else(|| panic!("missing profile for {node_type:?}")),
                ),
            };
            let node = NodeInstance::from_config(&config, "rack-01").unwrap();
            assert_eq!(node.node_type(), node_type);
        }
    }

    #[test]
    fn legacy_compute_types_use_code_defaults_without_a_profile() {
        let catalog = crate::config::hardware_profiles::HardwareProfileCatalog::default();
        for node_type in [
            NodeType::ComputeGb200Nvidia,
            NodeType::ComputeGb200Wiwynn,
            NodeType::ComputeGb300Nvidia,
            NodeType::ComputeGb300Lenovo,
            NodeType::ComputeGb300Supermicro,
            NodeType::ComputeVrnvl72Nvidia,
        ] {
            let runtime_config = catalog.runtime_config_for_request(node_type);
            assert!(runtime_config.is_none(), "{node_type:?}");
            let config = NodeConfig {
                recovery: None,
                id: "compute-01".to_owned(),
                node_type,
                bmc_endpoint: Some(endpoint_config("10.0.0.10", "00:00")),
                host_endpoint: None,
                expected_inventory: None,
                runtime_config,
            };

            let node = NodeInstance::from_config(&config, "rack-01")
                .expect("concrete implementation must not require a profile");

            assert_eq!(node.node_type(), node_type);
        }
    }

    #[test]
    fn lp30_builds_its_own_variant_without_switch_or_recovery_capabilities() {
        let config = NodeConfig {
            id: "lp30-01".to_owned(),
            node_type: NodeType::ComputeLp30Nvidia,
            bmc_endpoint: Some(endpoint_config("10.0.0.10", "00:00")),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        };

        let node = NodeInstance::from_config(&config, "rack-01").unwrap();

        assert!(matches!(&node, NodeInstance::ComputeLp30Nvidia(_)));
        assert_eq!(node.node_type(), NodeType::ComputeLp30Nvidia);
        assert!(node.recovery().is_none());
        assert!(node.require_nvidia_switch().is_err());
        assert_eq!(node.get_info()["type"], "compute_lp30_nvidia");
    }

    #[tokio::test]
    async fn forwards_bmc_aux_powercycle_capability_to_inner_node() {
        let calls = Arc::new(AtomicUsize::new(0));
        let node = NodeInstance::from_test_node(BmcPowercycleTestNode {
            calls: Arc::clone(&calls),
        });

        assert!(node.supports_bmc_aux_powercycle());
        node.bmc_aux_powercycle().await.unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn switch_capability_serializes_node_operations() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "state": "disabled"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let switch = Arc::new(SwitchGb200Nvidia::for_test(&server.uri()));
        let operation_guard = switch.op_lock.lock().await;
        let barrier = Arc::new(Barrier::new(2));
        let task = tokio::spawn({
            let switch = Arc::clone(&switch);
            let barrier = Arc::clone(&barrier);

            async move {
                barrier.wait().await;
                SwitchScaleUpManagement::get_cluster_state(switch.as_ref()).await
            }
        });

        barrier.wait().await;
        tokio::task::yield_now().await;

        assert!(!task.is_finished());
        assert!(server.received_requests().await.unwrap().is_empty());

        drop(operation_guard);
        let state = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert_eq!(state["state"], "disabled");
    }

    #[tokio::test]
    async fn gnmi_service_via_capability_trait_does_not_deadlock() {
        // Regression: the SwitchScaleUpManagement::gnmi_service wrapper must not
        // acquire op_lock, because the inherent SwitchGb200Nvidia::gnmi_service
        // already does. A second acquire on the non-reentrant tokio mutex
        // deadlocks the RPC before any NVUE request is issued (the production
        // path only reaches gnmi_service through this trait object, so the
        // switch-node unit tests -- which call the inherent method directly --
        // do not exercise it). Drive the no-op (already-disabled) path through
        // the trait and require it to finish well within a timeout.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/nvue_v1/system/gnmi-server"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "state": "disabled"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let switch = SwitchGb200Nvidia::for_test(&server.uri());

        let result = tokio::time::timeout(
            Duration::from_secs(5),
            SwitchScaleUpManagement::gnmi_service(&switch, false),
        )
        .await
        .expect("gnmi_service via capability trait deadlocked (op_lock acquired twice)")
        .expect("gnmi_service returned an error");

        assert_eq!(result["state"], "disabled");
    }
}
