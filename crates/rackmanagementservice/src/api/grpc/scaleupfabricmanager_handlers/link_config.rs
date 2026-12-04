/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Synchronous reads of switch administrative link states.

use std::collections::HashSet;

use super::explicit_link_state;
use crate::api::grpc::node_type_resolver::normalize_node_info;
use crate::api::grpc::server::RackManagerServiceImpl;

use futures::future::join_all;
use librms::protos::rack_manager as rm;
use nvue_client::interface::InterfaceLinkState;
use tonic::{Request, Response, Status};

/// Maximum characters in each per-switch error returned and logged by GET.
const MAX_LINK_ERROR_CHARS: usize = 1024;

impl RackManagerServiceImpl {
    /// Reads all supported effective link states; failed switches have no status entry.
    pub(crate) async fn handle_batch_get_scale_up_fabric_link_config(
        &self,
        request: Request<rm::BatchGetScaleUpFabricLinkConfigRequest>,
    ) -> Result<Response<rm::BatchGetScaleUpFabricLinkConfigResponse>, Status> {
        let request = request.into_inner();
        let nodes = request.nodes.map(|nodes| nodes.nodes).unwrap_or_default();

        validate_node_ids(nodes.iter())?;

        let domain = request.domain.as_deref();

        let results = join_all(nodes.into_iter().map(|mut node| async move {
            let result: Result<_, String> = async {
                normalize_node_info(&mut node).map_err(|error| error.to_string())?;

                let ephemeral = self
                    .build_ephemeral_switch(&node, domain)
                    .await
                    .map_err(|error| error.message)?;

                let adapter = ephemeral.switch().as_switch_gb200().ok_or_else(|| {
                    "switch does not support fabric link configuration".to_owned()
                })?;

                let interfaces = adapter
                    .get_scale_up_link_config()
                    .await
                    .map_err(|error| error.message)?;

                let links = interfaces
                    .keys()
                    .map(|interface_id| {
                        // Missing, unknown, and contradictory states are reported as unknown,
                        // never interpreted as enabled or disabled.
                        let state = match explicit_link_state(&interfaces, interface_id) {
                            Ok(Some(InterfaceLinkState::Up)) => rm::ScaleUpFabricLinkState::Up,
                            Ok(Some(InterfaceLinkState::Down)) => rm::ScaleUpFabricLinkState::Down,
                            _ => rm::ScaleUpFabricLinkState::Unspecified,
                        };

                        rm::ScaleUpFabricLinkStatus {
                            interface_id: interface_id.clone(),
                            state: state.into(),
                        }
                    })
                    .collect();

                Ok(rm::ScaleUpFabricSwitchLinkStatus {
                    node_id: node.node_id.clone(),
                    links,
                })
            }
            .await;

            let result = result.map_err(|error| {
                let error =
                    common::redaction::redact_secret_fields_bounded(&error, MAX_LINK_ERROR_CHARS);

                tracing::warn!(node_id = %node.node_id, %error, "fabric link request failed");

                error
            });

            (node.node_id, result)
        }))
        .await;

        let (response, switch_statuses) = batch_results(results);

        Ok(Response::new(rm::BatchGetScaleUpFabricLinkConfigResponse {
            response: Some(response),
            switch_statuses,
        }))
    }
}

/// Rejects empty or ambiguous batches before contacting any switch.
fn validate_node_ids<'a>(nodes: impl Iterator<Item = &'a rm::NodeInfo>) -> Result<(), Status> {
    let mut ids = HashSet::new();

    for node in nodes {
        if node.node_id.trim().is_empty() || !ids.insert(node.node_id.as_str()) {
            return Err(Status::invalid_argument(
                "switch node IDs must be nonempty and unique",
            ));
        }
    }

    if ids.is_empty() {
        return Err(Status::invalid_argument("at least 1 switch is required"));
    }

    Ok(())
}

/// Accounts for per-switch read results; callers log failures before aggregation.
fn batch_results<T>(results: Vec<(String, Result<T, String>)>) -> (rm::NodeBatchResponse, Vec<T>) {
    let total_nodes = results.len() as u32;
    let mut successful = Vec::new();

    let node_results = results
        .into_iter()
        .map(|(node_id, result)| {
            let (status, error_message) = match result {
                Ok(value) => {
                    successful.push(value);
                    (rm::ReturnCode::Success, String::new())
                }
                Err(error) => (rm::ReturnCode::Failure, error),
            };

            rm::NodeOperationResult {
                node_id,
                status: status.into(),
                error_message,
            }
        })
        .collect();

    let successful_nodes = successful.len() as u32;
    let failed_nodes = total_nodes - successful_nodes;

    let response = rm::NodeBatchResponse {
        status: if failed_nodes == 0 {
            rm::ReturnCode::Success
        } else {
            rm::ReturnCode::Failure
        }
        .into(),
        message: format!(
            "fabric link request completed: {successful_nodes} succeeded, {failed_nodes} failed"
        ),
        node_results,
        job_id: String::new(),
        stats: Some(rm::NodeOperationStats {
            total_nodes,
            successful_nodes,
            failed_nodes,
        }),
    };

    (response, successful)
}
