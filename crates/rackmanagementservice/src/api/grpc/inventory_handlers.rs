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
use crate::api::grpc::conversions::flatten_node_info;
use crate::api::grpc::node_type_resolver::resolve_node_info;
use crate::domain::node::{Node, NodeKind, device_info_fetch_timeout};
use crate::domain::rack::NodeConfig;
use crate::nodes::NodeInstance;

use futures::StreamExt;
use librms::protos::rack_manager as rm;
use serde_json::Value;

/// Maximum number of node device-info reads performed concurrently during a
/// fan-out. Bounds how many switch/BMC sessions RMS opens at once for a large
/// rack while still turning a sequential sum-of-latencies into a bounded
/// max-of-latencies.
const DEVICE_INFO_FETCH_CONCURRENCY: usize = 16;

impl RackManagerServiceImpl {
    pub(crate) async fn handle_batch_get_node_device_info(
        &self,
        req: tonic::Request<rm::BatchGetNodeDeviceInfoRequest>,
    ) -> std::result::Result<tonic::Response<rm::BatchGetNodeDeviceInfoResponse>, tonic::Status>
    {
        let r = req.into_inner();
        let mut result = rm::BatchGetNodeDeviceInfoResponse {
            status: rm::ReturnCode::Failure.into(),
            message: String::new(),
            node_device_details: Vec::new(),
            stats: Some(rm::NodeOperationStats {
                total_nodes: 0,
                successful_nodes: 0,
                failed_nodes: 0,
            }),
        };

        let nodes: Vec<rm::NodeInfo> = r.nodes.map(|ns| ns.nodes).unwrap_or_default();
        let total_nodes = nodes.len() as u32;
        if nodes.is_empty() {
            result.message = "No nodes specified in request".into();
            return Ok(tonic::Response::new(result));
        }

        // Phase 1: cheap synchronous validation + ephemeral node construction
        // (no network I/O). Failures become error entries keyed by request
        // index so the final output preserves request order.
        let mut outcomes: Vec<NodeDeviceInfoOutcome> = Vec::new();
        let mut ready: Vec<(usize, String, Arc<NodeInstance>)> = Vec::new();
        for (index, node_info) in nodes.iter().enumerate() {
            match self.build_batch_ephemeral_node(node_info) {
                Ok(Some(node)) => ready.push((index, node_info.node_id.clone(), node)),
                // Node type exposes no device info: record the "no device info"
                // outcome directly (counted as a success, no details emitted).
                Ok(None) => outcomes.push((index, node_info.node_id.clone(), Ok(None))),
                Err(message) => outcomes.push((index, node_info.node_id.clone(), Err(message))),
            }
        }

        // Phase 2: fan out the device-info reads (NVUE init + fetch)
        // concurrently with a bounded degree and a per-node deadline, so one
        // unreachable node cannot serialize the whole batch behind its timeout.
        let fetched: Vec<NodeDeviceInfoOutcome> =
            futures::stream::iter(ready.into_iter().map(|(index, node_id, node)| async move {
                let result = self
                    .read_node_device_info_with_deadline(&node_id, node.as_ref())
                    .await;
                (index, node_id, result)
            }))
            .buffer_unordered(DEVICE_INFO_FETCH_CONCURRENCY)
            .collect()
            .await;
        outcomes.extend(fetched);

        let (details, errors) = partition_device_info_outcomes(outcomes);
        result.node_device_details = details;

        if errors.is_empty() {
            result.status = rm::ReturnCode::Success.into();
            result.message = "Device info retrieved successfully".into();
        } else {
            let joined = errors.join("; ");
            tracing::error!(errors = %joined, "BatchGetNodeDeviceInfo completed with errors");
            result.message = format!("Completed with errors: {joined}");
            // If at least some nodes succeeded, still return FAILURE overall
            // but include the successful results
        }
        let failed_nodes = errors.len() as u32;
        result.stats = Some(rm::NodeOperationStats {
            total_nodes,
            successful_nodes: total_nodes.saturating_sub(failed_nodes),
            failed_nodes,
        });
        Ok(tonic::Response::new(result))
    }

    /// Read a single node's device info under a bounded deadline: configure the
    /// NVUE client, fetch device info, and shape it into a `NodeDeviceInfo`.
    ///
    /// Returns `Ok(Some(info))` on success, `Ok(None)` when the node type does
    /// not expose device info (skipped silently by callers), and `Err(message)`
    /// (without the `node_id=` prefix, which the caller adds) for an init/fetch
    /// failure, a populate failure, or a deadline overrun.
    ///
    /// The per-node-kind [`device_info_fetch_timeout`] backstop bounds only the
    /// client I/O, split across the two phases that actually perform it:
    ///
    /// - NVUE client setup, bounded here. It is not serialized by the node
    ///   `op_lock`, so bounding it cannot turn lock contention into a spurious
    ///   timeout, and it catches a stuck TLS/setup before it can stall a fan-out.
    /// - The device read itself, which takes the `op_lock` and then bounds its
    ///   own I/O internally (see `NvidiaGb200Compute::get_mnnvlink_topology` and
    ///   the `SwitchDeviceInfo::get_chassis_location_info` impl). Deliberately
    ///   *not* wrapped here: doing so would charge the `op_lock` wait against the
    ///   deadline, so an unrelated long-running operation on the same node (e.g.
    ///   a firmware upload) would spuriously fail an otherwise healthy read
    ///   instead of queuing behind it.
    ///
    /// A kind with no device-info I/O (powershelf) returns `None` from
    /// [`device_info_fetch_timeout`]; setup is then awaited unwrapped, since its
    /// `NodeInstance::get_device_info` is a synchronous `Ok(None)` and its NVUE
    /// client is absent, so there is nothing that could hang to bound.
    async fn read_node_device_info_with_deadline(
        &self,
        node_id: &str,
        node: &NodeInstance,
    ) -> std::result::Result<Option<rm::NodeDeviceInfo>, String> {
        let setup = self.initialize_nvue_client(node.nvue_client(), None);
        match device_info_fetch_timeout(node.node_type()) {
            Some(setup_timeout) => match tokio::time::timeout(setup_timeout, setup).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => return Err(error.message),
                Err(_elapsed) => {
                    return Err(format!(
                        "device-info client setup exceeded {}s deadline",
                        setup_timeout.as_secs()
                    ));
                }
            },
            None => setup.await.map_err(|error| error.message)?,
        }

        let device_info = node
            .get_device_info()
            .await
            .map_err(|error| error.message)?;

        let Some(device_info) = device_info else {
            return Ok(None);
        };

        let mut info = rm::NodeDeviceInfo {
            node_id: node_id.to_owned(),
            ..Default::default()
        };
        populate_node_device_info(&device_info, &mut info)?;
        Ok(Some(info))
    }

    /// Validate a batch `NodeInfo` and build the ephemeral node used for a
    /// device-info read. This is the synchronous, network-free half of the
    /// batch handler.
    ///
    /// Returns `Ok(Some(node))` for a node type that exposes device info,
    /// `Ok(None)` for a node type that has none (mirrors
    /// [`NodeInstance::get_device_info`], so those are reported as "no device
    /// info" rather than a failure), and `Err(message)` (bare; the caller
    /// prefixes `node_id=`) on a validation failure. Kept separate so the async
    /// device-info reads can be fanned out concurrently.
    pub(super) fn build_batch_ephemeral_node(
        &self,
        node_info: &rm::NodeInfo,
    ) -> std::result::Result<Option<Arc<NodeInstance>>, String> {
        let node_type = resolve_node_info(node_info).map_err(|error| error.to_string())?;

        // Power shelves expose no device info. Report success without requiring
        // endpoints or credentials or constructing a temporary node.
        if node_type.kind() == NodeKind::Powershelf {
            return Ok(None);
        }

        let flat = flatten_node_info(node_info).map_err(|e| e.message)?;

        if !flat.has_credentials_for_node_type(node_type) {
            let source = if node_type.kind() == NodeKind::Switch {
                "host"
            } else {
                "BMC"
            };
            return Err(format!("missing {source} credentials"));
        }

        // Switch device-info reads use host/NVUE. Keep BMC optional here so
        // host-only stateless switch reads work; compute reads require a BMC
        // endpoint for Redfish.
        let is_switch = node_type.kind() == NodeKind::Switch;

        let bmc_endpoint = if is_switch {
            flat.optional_bmc_endpoint(self.insecure_bmc)
                .map_err(|e| e.message)?
        } else {
            Some(
                flat.bmc_endpoint(self.insecure_bmc)
                    .map_err(|e| e.message)?,
            )
        };

        let host_endpoint = if is_switch {
            flat.switch_host_management_endpoint()
                .map(Some)
                .map_err(|e| e.message)?
        } else if node_type.supports_flint_inband_firmware() {
            flat.optional_compute_host_ssh_endpoint()
                .map_err(|e| e.message)?
        } else {
            flat.optional_host_endpoint().map_err(|e| e.message)?
        };

        let config = NodeConfig {
            id: node_info.node_id.clone(),
            node_type,
            bmc_endpoint,
            host_endpoint,
            expected_inventory: None,
            recovery: None,
            runtime_config: self.hardware_profiles.runtime_config_for_request(node_type),
        };

        NodeInstance::create(&config, node_info.rack_id.as_str())
            .map(Some)
            .map_err(|e| e.message)
    }
}

/// Per-node outcome of a device-info fan-out, keyed by the caller's original
/// index so results can be reassembled deterministically after a concurrent
/// (out-of-order) fan-out. `Ok(None)` marks a node type without device info.
type NodeDeviceInfoOutcome = (
    usize,
    String,
    std::result::Result<Option<rm::NodeDeviceInfo>, String>,
);

/// Split indexed per-node outcomes into ordered device-info details and error
/// strings. Both are returned in ascending-index order, so a concurrent fan-out
/// still yields deterministic, request-order output. `Ok(None)` outcomes are
/// node types without device info and are dropped (the caller counts them as
/// successes). Error entries are prefixed with `node_id=<id>:`.
fn partition_device_info_outcomes(
    mut outcomes: Vec<NodeDeviceInfoOutcome>,
) -> (Vec<rm::NodeDeviceInfo>, Vec<String>) {
    outcomes.sort_by_key(|(index, _, _)| *index);

    let mut details = Vec::new();
    let mut errors = Vec::new();
    for (_, node_id, outcome) in outcomes {
        match outcome {
            Ok(Some(info)) => details.push(info),
            Ok(None) => {}
            Err(message) => errors.push(format!("node_id={node_id}: {message}")),
        }
    }
    (details, errors)
}

// Populate `NodeDeviceInfo` optional numeric fields from a JSON payload shaped like
// either `{chassis_sn, slot_number, tray_index}` (compute) or
// `{switch_info: {chassis_sn, slot_number, tray_index, ...}}` (switch).
// Numeric string values are parsed as integers; empty strings are treated as
// "absent". Real topology fields may be absent, alphanumeric, or larger than
// the current proto can represent, so unrepresentable optional values are
// omitted instead of failing the entire device-info response.
fn populate_node_device_info(
    source: &Value,
    target: &mut rm::NodeDeviceInfo,
) -> std::result::Result<(), String> {
    let payload = source.get("switch_info").unwrap_or(source);

    target.chassis_sn = extract_optional_i64(payload, "chassis_sn");
    target.slot_number = extract_optional_u32(payload, "slot_number");
    target.tray_index = extract_optional_u32(payload, "tray_index");
    Ok(())
}

fn extract_optional_i64(payload: &Value, field: &str) -> Option<i64> {
    match payload.get(field)? {
        Value::Number(n) => n.as_i64(),
        Value::String(s) if !s.is_empty() => s.parse::<i64>().ok(),
        _ => None,
    }
}

fn extract_optional_u32(payload: &Value, field: &str) -> Option<u32> {
    extract_optional_i64(payload, field).and_then(|v| u32::try_from(v).ok())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::api::grpc::node_type_resolver::INVENTORY_PROFILE_ATTRIBUTE;
    use crate::domain::node::{
        COMPUTE_DEVICE_INFO_FETCH_TIMEOUT, NodeType, SWITCH_DEVICE_INFO_FETCH_TIMEOUT,
    };

    use serde_json::json;

    #[test]
    fn recovery_profile_for_node_resolves_the_trimmed_descriptor_name() {
        let mut service = RackManagerServiceImpl::new_for_test();

        service.recovery_profiles = serde_json::from_value(json!({
            "gb200-compute-variant-a": { "regular_bundle": ["HGX_FW_FPGA_0"] }
        }))
        .unwrap();
        let node = |profile: Option<&str>| rm::NodeInfo {
            node_id: "compute-1".to_owned(),
            rack_id: "rack-1".to_owned(),
            node_descriptor: profile.map(|profile| rm::NodeDescriptor {
                attributes: HashMap::from([(
                    INVENTORY_PROFILE_ATTRIBUTE.to_owned(),
                    profile.to_owned(),
                )]),
            }),
            ..Default::default()
        };

        // The trimmed name resolves to the table as written.
        let bound = service
            .recovery_profile_for_node(&node(Some(" gb200-compute-variant-a ")))
            .unwrap()
            .expect("the profile has a recovery table");
        assert_eq!(
            bound.parse::<serde_json::Value>().unwrap()["regular_bundle"],
            json!(["HGX_FW_FPGA_0"])
        );
        // No descriptor, or a profile without a recovery table: detection
        // off, not an error.
        assert!(
            service
                .recovery_profile_for_node(&node(None))
                .unwrap()
                .is_none()
        );
        assert!(
            service
                .recovery_profile_for_node(&node(Some("no-recovery-table")))
                .unwrap()
                .is_none()
        );
        // A blank name is this resolver's own error, whatever other
        // resolvers did before it.
        let error = service
            .recovery_profile_for_node(&node(Some("  ")))
            .unwrap_err();
        assert!(
            error
                .message
                .contains("inventory_profile must not be empty")
        );
    }

    #[test]
    fn populate_node_device_info_preserves_numeric_chassis_serials() {
        let source = json!({
            "chassis_sn": "1000000000070",
            "slot_number": 69,
            "tray_index": 103,
        });
        let mut target = rm::NodeDeviceInfo {
            node_id: "node-1".to_owned(),
            ..Default::default()
        };

        populate_node_device_info(&source, &mut target).unwrap();

        assert_eq!(target.chassis_sn, Some(1_000_000_000_070));
        assert_eq!(target.slot_number, Some(69));
        assert_eq!(target.tray_index, Some(103));
    }

    #[test]
    fn populate_node_device_info_tolerates_alphanumeric_chassis_serials() {
        let source = json!({
            "chassis_sn": "MT2504601BF4",
            "slot_number": 69,
            "tray_index": 103,
        });
        let mut target = rm::NodeDeviceInfo {
            node_id: "node-1".to_owned(),
            ..Default::default()
        };

        populate_node_device_info(&source, &mut target).unwrap();

        assert_eq!(target.chassis_sn, None);
        assert_eq!(target.slot_number, Some(69));
        assert_eq!(target.tray_index, Some(103));
    }

    #[test]
    fn populate_node_device_info_tolerates_unrepresentable_optional_numbers() {
        let source = json!({
            "chassis_sn": 999999999999999999_i64,
            "slot_number": 999999999999_i64,
            "tray_index": "not-a-number",
        });
        let mut target = rm::NodeDeviceInfo {
            node_id: "node-1".to_owned(),
            ..Default::default()
        };

        populate_node_device_info(&source, &mut target).unwrap();

        assert_eq!(target.chassis_sn, Some(999999999999999999_i64));
        assert_eq!(target.slot_number, None);
        assert_eq!(target.tray_index, None);
    }

    #[test]
    fn partition_device_info_outcomes_orders_by_index_and_buckets_outcomes() {
        // Deliberately out of index order to prove the sort restores order.
        let outcomes: Vec<NodeDeviceInfoOutcome> = vec![
            (
                2,
                "c".to_owned(),
                Ok(Some(rm::NodeDeviceInfo {
                    node_id: "c".to_owned(),
                    chassis_sn: Some(3),
                    ..Default::default()
                })),
            ),
            (0, "a".to_owned(), Err("boom".to_owned())),
            (1, "b".to_owned(), Ok(None)),
            (
                3,
                "d".to_owned(),
                Ok(Some(rm::NodeDeviceInfo {
                    node_id: "d".to_owned(),
                    chassis_sn: Some(4),
                    ..Default::default()
                })),
            ),
        ];

        let (details, errors) = partition_device_info_outcomes(outcomes);

        // `Ok(None)` is dropped; errors carry the `node_id=` prefix.
        assert_eq!(errors, vec!["node_id=a: boom".to_owned()]);
        // Details preserve ascending-index order regardless of input order.
        assert_eq!(
            details
                .iter()
                .map(|d| d.node_id.as_str())
                .collect::<Vec<_>>(),
            vec!["c", "d"]
        );
        assert_eq!(details[0].chassis_sn, Some(3));
        assert_eq!(details[1].chassis_sn, Some(4));
    }

    fn powershelf_node_info(node_id: &str, node_type: rm::NodeType) -> rm::NodeInfo {
        rm::NodeInfo {
            node_id: node_id.to_owned(),
            rack_id: "rack-1".to_owned(),
            r#type: Some(node_type as i32),
            ..Default::default()
        }
    }

    #[test]
    fn build_batch_ephemeral_node_short_circuits_powershelves_to_no_device_info() {
        let service = RackManagerServiceImpl::new_for_test();

        // Every powershelf kind exposes no device info, so all resolve to
        // `Ok(None)` up front — no credentials/endpoints required and no node
        // built. This notably includes the Liteon variants, which previously
        // still had to pass credential validation to build an ephemeral node.
        for node_type in [
            rm::NodeType::PowershelfGb200Liteon,
            rm::NodeType::PowershelfGb200Delta,
            rm::NodeType::PowershelfGb300Liteon,
            rm::NodeType::PowershelfGb300Delta,
        ] {
            let outcome = service
                .build_batch_ephemeral_node(&powershelf_node_info("psu", node_type))
                .expect("powershelf should not error");
            assert!(
                outcome.is_none(),
                "{node_type:?} should short-circuit to no-device-info without creds"
            );
        }

        // Other node kinds still run validation: a compute node missing BMC
        // credentials is still rejected rather than silently short-circuited.
        let compute = rm::NodeInfo {
            node_id: "compute-1".to_owned(),
            rack_id: "rack-1".to_owned(),
            r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
            ..Default::default()
        };
        assert!(
            service.build_batch_ephemeral_node(&compute).is_err(),
            "non-powershelf node kinds must still be validated"
        );
    }

    #[tokio::test]
    async fn batch_device_info_reports_powershelves_as_no_device_info() {
        let service = RackManagerServiceImpl::new_for_test();

        // Mix Liteon and Delta variants, all without credentials, to prove every
        // powershelf kind is reported uniformly as success/no-details.
        let resp = service
            .handle_batch_get_node_device_info(tonic::Request::new(
                rm::BatchGetNodeDeviceInfoRequest {
                    nodes: Some(rm::NodeSet {
                        nodes: vec![
                            powershelf_node_info("psu-200l", rm::NodeType::PowershelfGb200Liteon),
                            powershelf_node_info("psu-200d", rm::NodeType::PowershelfGb200Delta),
                            powershelf_node_info("psu-300l", rm::NodeType::PowershelfGb300Liteon),
                            powershelf_node_info("psu-300d", rm::NodeType::PowershelfGb300Delta),
                        ],
                    }),
                },
            ))
            .await
            .unwrap()
            .into_inner();

        // Mirrors NodeInstance::get_device_info:
        // no device info means success with no details, not a failed node.
        let stats = resp.stats.expect("stats present");
        assert_eq!(stats.total_nodes, 4);
        assert_eq!(stats.failed_nodes, 0);
        assert_eq!(stats.successful_nodes, 4);
        assert!(resp.node_device_details.is_empty());
        assert_eq!(resp.status, rm::ReturnCode::Success as i32);
    }

    #[test]
    fn device_info_fetch_timeout_is_keyed_by_node_kind() {
        // Compute device info walks a multi-GET Redfish sequence, so its
        // backstop must sit above the switch (NVUE) ceiling to avoid preempting
        // a slow-but-responsive BMC mid-discovery.
        assert_eq!(
            device_info_fetch_timeout(NodeType::ComputeGb200Nvidia),
            Some(COMPUTE_DEVICE_INFO_FETCH_TIMEOUT)
        );
        assert_eq!(
            device_info_fetch_timeout(NodeType::SwitchGb200Nvidia),
            Some(SWITCH_DEVICE_INFO_FETCH_TIMEOUT)
        );
        // Powershelves expose no device info (get_device_info is a synchronous
        // Ok(None)), so there is nothing to bound and no timeout is armed.
        assert_eq!(
            device_info_fetch_timeout(NodeType::PowershelfGb200Delta),
            None
        );
        assert!(COMPUTE_DEVICE_INFO_FETCH_TIMEOUT > SWITCH_DEVICE_INFO_FETCH_TIMEOUT);
    }
}
