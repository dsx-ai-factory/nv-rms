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

use super::server::RackManagerServiceImpl;
use crate::api::grpc::conversions::{flatten_node_info, power_state_to_string};
use crate::api::grpc::node_type_resolver::resolve_node_info;
use crate::domain::node::{Node, NodeKind, PowerOp, PowerTargetType};
use crate::domain::rack::{Endpoint, EndpointConfig, NodeConfig};
use crate::nodes::NodeInstance;

use librms::protos::rack_manager as rm;

impl RackManagerServiceImpl {
    /// Apply the operation to caller-supplied nodes and report independent per-node failures.
    pub(crate) async fn handle_batch_set_power_state(
        &self,
        req: tonic::Request<rm::BatchSetPowerStateRequest>,
    ) -> std::result::Result<tonic::Response<rm::BatchSetPowerStateResponse>, tonic::Status> {
        let r = req.into_inner();
        let mut batch = rm::NodeBatchResponse {
            status: rm::ReturnCode::Failure.into(),
            message: String::new(),
            node_results: Vec::new(),
            job_id: String::new(),
            stats: None,
        };

        let nodes: Vec<rm::NodeInfo> = r.nodes.map(|ns| ns.nodes).unwrap_or_default();
        let total_nodes = nodes.len() as u32;
        let mut successful_nodes = 0;
        let mut failed_nodes = 0;
        if nodes.is_empty() {
            batch.message = "No nodes specified in request".into();
            return Ok(tonic::Response::new(batch_set_power_state_response(
                batch,
                total_nodes,
                successful_nodes,
                failed_nodes,
            )));
        }

        let op = rm::PowerOperation::try_from(r.operation)
            .ok()
            .and_then(|op| PowerOp::try_from(op).ok())
            .ok_or_else(|| {
                tonic::Status::invalid_argument(format!("invalid operation: {}", r.operation))
            })?;

        for node_info in nodes {
            let node_id = node_info.node_id.clone();

            //
            // NOTE:
            //
            // Batch power uses caller-supplied endpoints and does not look up
            // inventory or join registered-rack power serialization.
            //

            let node = match build_ephemeral_power_node(
                &node_info,
                &self.hardware_profiles,
                self.insecure_bmc,
            ) {
                Ok(node) => node,
                Err(e) => {
                    tracing::error!(
                        node = %node_id,
                        rack = %node_info.rack_id,
                        error = %e,
                        "failed to construct unregistered node"
                    );
                    failed_nodes += 1;
                    batch
                        .node_results
                        .push(node_power_result(node_id, rm::ReturnCode::Failure, e));
                    continue;
                }
            };

            match node.set_power_state(op, power_target(op)).await {
                Ok(()) => {
                    tracing::info!(
                        node = %node_id,
                        rack = %node_info.rack_id,
                        node_type = %node.node_type(),
                        ?op,
                        "unregistered node power operation completed"
                    );
                    successful_nodes += 1;
                    batch.node_results.push(node_power_result(
                        node_id,
                        rm::ReturnCode::Success,
                        String::new(),
                    ));
                }
                Err(e) => {
                    let error_message = e.message;
                    tracing::error!(
                        node = %node_id,
                        rack = %node_info.rack_id,
                        node_type = %node.node_type(),
                        error = %error_message,
                        "unregistered node power operation failed"
                    );
                    failed_nodes += 1;
                    batch.node_results.push(node_power_result(
                        node_id,
                        rm::ReturnCode::Failure,
                        error_message,
                    ));
                }
            }
        }

        if failed_nodes == 0 {
            batch.status = rm::ReturnCode::Success.into();
            batch.message = format!(
                "Power operation completed for {}/{} nodes",
                successful_nodes, total_nodes
            );
        } else {
            batch.message = format!(
                "Power operation completed with {} successes and {} failures out of {} nodes",
                successful_nodes, failed_nodes, total_nodes
            );
        }

        Ok(tonic::Response::new(batch_set_power_state_response(
            batch,
            total_nodes,
            successful_nodes,
            failed_nodes,
        )))
    }

    pub(crate) async fn handle_batch_get_power_state(
        &self,
        req: tonic::Request<rm::BatchGetPowerStateRequest>,
    ) -> std::result::Result<tonic::Response<rm::BatchGetPowerStateResponse>, tonic::Status> {
        let r = req.into_inner();
        let mut batch = rm::NodeBatchResponse {
            status: rm::ReturnCode::Failure.into(),
            message: String::new(),
            node_results: Vec::new(),
            job_id: String::new(),
            stats: None,
        };
        let mut node_power_states: Vec<rm::NodePowerState> = Vec::new();

        let nodes: Vec<rm::NodeInfo> = r.nodes.map(|ns| ns.nodes).unwrap_or_default();
        let total_nodes = nodes.len() as u32;
        let mut successful_nodes = 0;
        let mut failed_nodes = 0;
        if nodes.is_empty() {
            batch.message = "No nodes specified in request".into();
            return Ok(tonic::Response::new(batch_get_power_state_response(
                batch,
                node_power_states,
                total_nodes,
                successful_nodes,
                failed_nodes,
            )));
        }

        for node_info in nodes {
            let node_id = node_info.node_id.clone();
            let node = match build_ephemeral_power_node(
                &node_info,
                &self.hardware_profiles,
                self.insecure_bmc,
            ) {
                Ok(node) => node,
                Err(e) => {
                    tracing::error!(
                        node = %node_id,
                        rack = %node_info.rack_id,
                        error = %e,
                        "failed to construct unregistered node"
                    );
                    failed_nodes += 1;
                    batch
                        .node_results
                        .push(node_power_result(node_id, rm::ReturnCode::Failure, e));
                    continue;
                }
            };

            match node.get_power_state().await {
                Ok(state) => {
                    let pstate = power_state_to_string(state).to_owned();
                    tracing::info!(
                        node = %node_id,
                        rack = %node_info.rack_id,
                        node_type = %node.node_type(),
                        %pstate,
                        "unregistered node power state queried"
                    );
                    successful_nodes += 1;
                    batch.node_results.push(node_power_result(
                        node_id.clone(),
                        rm::ReturnCode::Success,
                        String::new(),
                    ));
                    node_power_states.push(rm::NodePowerState { node_id, pstate });
                }
                Err(e) => {
                    let error_message = e.message;
                    tracing::error!(
                        node = %node_id,
                        rack = %node_info.rack_id,
                        node_type = %node.node_type(),
                        error = %error_message,
                        "unregistered node power state query failed"
                    );
                    failed_nodes += 1;
                    batch.node_results.push(node_power_result(
                        node_id,
                        rm::ReturnCode::Failure,
                        error_message,
                    ));
                }
            }
        }

        if failed_nodes == 0 {
            batch.status = rm::ReturnCode::Success.into();
            batch.message = format!(
                "Power state queried for {}/{} nodes",
                successful_nodes, total_nodes
            );
        } else {
            batch.message = format!(
                "Power state query completed with {} successes and {} failures out of {} nodes",
                successful_nodes, failed_nodes, total_nodes
            );
        }

        Ok(tonic::Response::new(batch_get_power_state_response(
            batch,
            node_power_states,
            total_nodes,
            successful_nodes,
            failed_nodes,
        )))
    }
}

/// Auxiliary cycles act on the BMC; existing power RPC operations retain their system target.
fn power_target(op: PowerOp) -> PowerTargetType {
    if op == PowerOp::AuxPowerCycle {
        PowerTargetType::BMC
    } else {
        PowerTargetType::System
    }
}

pub(crate) fn build_ephemeral_power_node(
    node_info: &rm::NodeInfo,
    hardware_profiles: &crate::config::hardware_profiles::HardwareProfileCatalog,
    insecure_bmc: bool,
) -> std::result::Result<Arc<NodeInstance>, String> {
    let node_type = resolve_node_info(node_info).map_err(|error| error.to_string())?;

    let flat = flatten_node_info(node_info).map_err(|e| e.message)?;

    if node_type.kind() == NodeKind::Switch {
        // Switch power is a BMC/Redfish workflow. Even if the caller supplied a
        // host_endpoint for NVUE, all power operations need BMC details so
        // RMS does not send Redfish power commands to the host endpoint.
        let Some(bmc) = flat.bmc.as_ref() else {
            return Err(format!(
                "Missing BMC IP address for node {}",
                node_info.node_id
            ));
        };
        if bmc.ip_address.is_empty() {
            return Err(format!(
                "Missing BMC IP address for node {}",
                node_info.node_id
            ));
        }

        let Some(credentials) = bmc
            .credentials
            .as_ref()
            .filter(|credentials| credentials.has_auth_material())
        else {
            return Err(format!(
                "Missing BMC credentials for node {}",
                node_info.node_id
            ));
        };

        let port = flat.resolve_bmc_port().map_err(|e| e.message)?;
        let config = NodeConfig {
            id: node_info.node_id.clone(),
            node_type,
            bmc_endpoint: Some(EndpointConfig::with_credentials(
                Endpoint {
                    ip_address: bmc.ip_address.clone(),
                    mac_address: bmc.mac_address.clone(),
                    port,
                    host_name: None,
                },
                Some(credentials.clone()),
                insecure_bmc,
            )),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: hardware_profiles.runtime_config_for_request(node_type),
        };

        return NodeInstance::create(&config, &node_info.rack_id).map_err(|e| e.message);
    }

    if !flat.has_credentials_for_node_type(node_type) {
        return Err(format!(
            "Missing BMC credentials for node {}",
            node_info.node_id
        ));
    }

    let config = NodeConfig {
        id: node_info.node_id.clone(),
        node_type,
        bmc_endpoint: Some(flat.bmc_endpoint(insecure_bmc).map_err(|e| e.message)?),
        host_endpoint: flat.optional_host_endpoint().map_err(|e| e.message)?,
        expected_inventory: None,
        recovery: None,
        runtime_config: hardware_profiles.runtime_config_for_request(node_type),
    };

    NodeInstance::create(&config, &node_info.rack_id).map_err(|e| e.message)
}

fn node_power_result(
    node_id: String,
    status: rm::ReturnCode,
    error_message: String,
) -> rm::NodeOperationResult {
    rm::NodeOperationResult {
        node_id,
        status: status.into(),
        error_message,
    }
}

fn batch_set_power_state_response(
    mut batch: rm::NodeBatchResponse,
    total_nodes: u32,
    successful_nodes: u32,
    failed_nodes: u32,
) -> rm::BatchSetPowerStateResponse {
    batch.stats = Some(rm::NodeOperationStats {
        total_nodes,
        successful_nodes,
        failed_nodes,
    });

    rm::BatchSetPowerStateResponse {
        response: Some(batch),
    }
}

fn batch_get_power_state_response(
    mut batch: rm::NodeBatchResponse,
    node_power_states: Vec<rm::NodePowerState>,
    total_nodes: u32,
    successful_nodes: u32,
    failed_nodes: u32,
) -> rm::BatchGetPowerStateResponse {
    batch.stats = Some(rm::NodeOperationStats {
        total_nodes,
        successful_nodes,
        failed_nodes,
    });

    rm::BatchGetPowerStateResponse {
        response: Some(batch),
        node_power_states,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keep the new BMC routing isolated from all existing power operation targets.
    #[test]
    fn auxiliary_power_cycle_is_the_only_bmc_targeted_power_operation() {
        assert_eq!(power_target(PowerOp::AuxPowerCycle), PowerTargetType::BMC);
        for op in [
            PowerOp::On,
            PowerOp::Off,
            PowerOp::ForceOn,
            PowerOp::ForceOff,
            PowerOp::PowerCycle,
            PowerOp::GracefulShutdown,
            PowerOp::GracefulRestart,
            PowerOp::ForceRestart,
            PowerOp::Nmi,
        ] {
            assert_eq!(power_target(op), PowerTargetType::System, "{op:?}");
        }
    }
}
