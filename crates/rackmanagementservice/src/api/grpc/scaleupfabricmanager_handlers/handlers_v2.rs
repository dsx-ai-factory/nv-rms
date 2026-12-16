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

//! Declarative scale-up fabric manager V2 reconciliation and status RPC handlers.
//!
//! Requests use caller-supplied switch identities and credentials. The handlers
//! reconcile only drifted state, then verify the complete observed fabric.

mod inspection;
mod inventory;
mod layout;
mod layout_planner;
mod observations;
mod optional_configs;

use std::collections::HashSet;
use std::future::Future;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use crate::api::grpc::node_type_resolver::{
    NodeTypeResolutionError, normalize_node_info, resolve_node_info,
};
use crate::api::grpc::switch_scope::{
    request_switch_scopes, require_no_fabric_operation, switch_scopes_for_mutation,
};
use crate::config::fabric_layout::{validate_static_config_key, validate_static_config_value};
use crate::domain::node::{NodeKind, NodeType};
use crate::libnmxc::{
    NMX_C_FM_CONFIG_FILE, NMX_C_SM_CONFIG_FILE, NMX_C_TOPOLOGY_KEY, Nmxc, static_config_file_values,
};
use crate::nodes::SwitchScaleUpManagement;
use crate::nodes::nvos::NvBridge;
use crate::nodes::switch_gb200_nvidia::config;
use crate::orchestrator::job_lifecycle::{JobError, JobFailure, JobScope};
use crate::orchestrator::job_tracker::{JobType, RmsJobHandle, job_error_of};
use crate::utilities::error::{ErrorCode, Result as RmsResult, RmsError};

use futures::future::join_all;
use librms::protos::rack_manager as rm;
use librms::protos::rack_manager_v2 as rm_v2;
use nvue_client::cluster::{
    ClusterNodeServerAddresses, ClusterState, InterfaceType, NMX_CONTROLLER_APP_NAME,
    NmxControlPlaneState,
};
use nvue_client::{Client as NvueClient, DEFAULT_TIMEOUT as NVUE_DEFAULT_TIMEOUT};
use tokio_util::sync::CancellationToken;

use super::super::server::RackManagerServiceImpl;
use super::{
    EphemeralSwitch, NMX_TOPOLOGY_UNKNOWN, NmxControllerConnectError, build_ephemeral_switch,
    disable_insecure_nmx_controller_mtls,
};

// ── NMX controller helpers ────────────────────────────────────────────

const NMX_CONTROLLER_CONFIGURED_TIMEOUT: Duration =
    Duration::from_secs(config::NMX_CONTROLLER_CONFIGURED_TIMEOUT_SECONDS);

const NMX_CONTROLLER_CONFIGURED_POLL_DELAY: Duration =
    Duration::from_secs(config::DEFAULT_POLL_INTERVAL_SECONDS);

/// Bounds one NMX Controller topology read used to count discovered switch trays.
const NMX_SWITCH_DISCOVERY_READ_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a failed discovery restart watches NMX Controller for a late stop.
const NMX_CONTROLLER_RESTART_SETTLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Smallest NMX-C HA cluster size (NVOS quorum).
const NMX_C_HA_MIN_SIZE: u32 = 3;

/// Largest NMX-C HA cluster size (NVOS quorum).
const NMX_C_HA_MAX_SIZE: u32 = 255;

/// Normalizes V2 nodes while preserving scoped descriptor-backed FM config.
///
/// Unsupported descriptors return their node-type resolution error unchanged.
pub(crate) fn normalize_v2_node_set(
    node_set: &mut Option<rm::NodeSet>,
) -> std::result::Result<(), NodeTypeResolutionError> {
    if let Some(node_set) = node_set {
        for node in &mut node_set.nodes {
            // Generic normalization treats the descriptor as node-type metadata
            // and may replace or remove it.
            let optional_configs =
                optional_configs::OptionalNodeConfigs::take_from(node.node_descriptor.as_mut());

            let result = normalize_node_info(node).map(|_| ());

            // Restore before propagating the result so job handoff retains the
            // config and failed normalization does not consume request data.
            optional_configs.restore_to(&mut node.node_descriptor);
            result?;
        }
    }

    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct NmxControllerConvergenceFailure {
    message: String,
    soft_reset_eligible: bool,
}

/// Node addresses managed through the primary and optional secondary interfaces.
#[derive(Debug, PartialEq, Eq)]
struct NodeIpAddresses {
    primary: ClusterNodeServerAddresses,
    secondary: Option<ClusterNodeServerAddresses>,
}

/// Retains the authenticated device and its address sets for rollback.
struct NodeIpSnapshot {
    prepared_switch: EphemeralSwitch,
    node_ips: ClusterNodeServerAddresses,
    secondary_node_ips: Option<ClusterNodeServerAddresses>,

    /// Secondary interface support discovered before capturing address state.
    capabilities: NvBridge,
}

/// Captures the original cluster state and optional node-interface state.
struct SwitchSnapshot {
    node: rm::NodeInfo,
    enabled: bool,
    node_ip: Option<NodeIpSnapshot>,
}

/// Captures primary state and any secondary state the workflow will change while
/// retaining the authenticated switch for mutation and rollback.
async fn prepare_node_ip_snapshot(
    service: &RackManagerServiceImpl,
    node: &rm::NodeInfo,
    request_domain: Option<&str>,
    require_secondary_interface: bool,
) -> std::result::Result<NodeIpSnapshot, String> {
    let mut normalized = node.clone();

    normalize_node_info(&mut normalized)
        .map_err(|error| format!("failed to resolve switch '{}': {error}", node.node_id))?;

    let prepared_switch = service
        .build_ephemeral_switch(&normalized, request_domain)
        .await
        .map_err(|error| {
            format!(
                "failed to prepare switch '{}': {}",
                node.node_id, error.message
            )
        })?;

    let switch = prepared_switch.switch.as_switch_gb200().ok_or_else(|| {
        format!(
            "node IP target '{}' did not resolve to an NVIDIA switch",
            node.node_id
        )
    })?;

    // An omitted secondary list still needs a snapshot before clearing.
    let capabilities = NvBridge::discover(switch).await.map_err(|error| {
        format!(
            "failed to probe NVBridge secondary cluster-node interface on '{}': {}",
            node.node_id, error.message
        )
    })?;

    if require_secondary_interface && !capabilities.is_supported() {
        return Err(format!(
            "NVBridge secondary cluster-node interface is not available on '{}': \
             GET /nvue_v1/cluster/node/secondary returned 404",
            node.node_id
        ));
    }

    if matches!(capabilities, NvBridge::Unsupported) {
        tracing::warn!(
            node_id = %node.node_id,
            "NVBridge secondary interface is absent; skipping secondary node-IP read and clear"
        );
    }

    let node_ips = switch
        .get_node_ips(InterfaceType::Primary)
        .await
        .map_err(|error| {
            format!(
                "failed to read node IP addresses from '{}': {}",
                node.node_id, error.message
            )
        })?;

    let secondary_node_ips = if capabilities.is_supported() {
        Some(
            switch
                .get_node_ips(InterfaceType::Secondary)
                .await
                .map_err(|error| {
                    format!(
                        "failed to read secondary node IP addresses from '{}': {}",
                        node.node_id, error.message
                    )
                })?,
        )
    } else {
        None
    };

    Ok(NodeIpSnapshot {
        prepared_switch,
        node_ips,
        secondary_node_ips,
        capabilities,
    })
}

/// Builds primary and optional secondary addresses for the node-IP path.
///
/// The first additional host endpoint supplies the secondary address. Later
/// entries are ignored. Primary and secondary addresses must be distinct, and
/// secondary addresses must be unique across nodes.
fn get_node_ips(
    nodes: &[rm::NodeInfo],
    insecure_bmc: bool,
) -> std::result::Result<NodeIpAddresses, String> {
    let mut primary = ClusterNodeServerAddresses::new();
    let mut secondary = ClusterNodeServerAddresses::new();

    for node in nodes {
        let mut normalized = node.clone();

        let node_type = normalize_node_info(&mut normalized)
            .map_err(|error| format!("failed to resolve node '{}': {error}", node.node_id))?;

        if node_type != NodeType::SwitchVrnvl72Nvidia {
            return Err(format!(
                "node IP configuration does not support node '{}'",
                node.node_id
            ));
        }

        let switch = build_ephemeral_switch(&normalized, insecure_bmc).map_err(|error| {
            format!(
                "failed to resolve node IP for '{}': {}",
                node.node_id, error.message
            )
        })?;

        primary.insert(switch.target_ip);

        let secondary_address = node
            .additional_host_endpoints
            .first()
            .map(|endpoint| {
                let interface = endpoint.interface.as_ref().ok_or_else(|| {
                    format!(
                        "secondary management interface for node '{}' must contain a network interface",
                        node.node_id
                    )
                })?;

                interface.ip_address.parse::<IpAddr>().map_err(|error| {
                    format!(
                        "secondary management interface for node '{}' has invalid IP address '{}': {}",
                        node.node_id, interface.ip_address, error
                    )
                })
            })
            .transpose()?;

        if let Some(address) = secondary_address
            && !secondary.insert(address)
        {
            return Err(format!(
                "nodes contains duplicate secondary management IP address {address}"
            ));
        }
    }

    if !primary.is_disjoint(&secondary) {
        return Err("primary and secondary management IP addresses overlap".to_owned());
    }

    Ok(NodeIpAddresses {
        primary,
        secondary: (!secondary.is_empty()).then_some(secondary),
    })
}

fn get_node_ips_for_request(
    node_type: NodeType,
    nodes: &[rm::NodeInfo],
    insecure_bmc: bool,
) -> std::result::Result<Option<NodeIpAddresses>, String> {
    // Scan every node before dispatching by selected type so a mixed topology
    // cannot bypass node IP compatibility validation.
    let mut requires_node_ips = false;
    let mut incompatible_node_id = None;

    for node in nodes {
        let node_type = resolve_node_info(node)
            .map_err(|error| format!("failed to resolve node '{}': {error}", node.node_id))?;

        if node_type == NodeType::SwitchVrnvl72Nvidia {
            requires_node_ips = true;
        } else if incompatible_node_id.is_none() {
            incompatible_node_id = Some(node.node_id.as_str());
        }
    }

    if requires_node_ips && let Some(node_id) = incompatible_node_id {
        return Err(format!(
            "node IP configuration does not support node '{node_id}'"
        ));
    }

    if node_type == NodeType::SwitchVrnvl72Nvidia {
        get_node_ips(nodes, insecure_bmc).map(Some)
    } else {
        Ok(None)
    }
}

/// Waits for configured state and soft-resets one observed unhealthy controller.
///
/// Static-config readback only proves that NMX-C stored the requested values.
/// The controller can continue through transitional states afterward. This poll
/// treats only `CONTROL_PLANE_STATE_CONFIGURED` as success. After a full
/// convergence window with a reported non-configured state, it restarts NMX
/// Controller once and grants a fresh full window. NVUE-only failures do not
/// prove that the controller is unhealthy and therefore do not trigger restart.
async fn wait_for_nmx_controller_configured(
    switch: &dyn SwitchScaleUpManagement,
    nvue: &NvueClient,
    node_id: &str,
) -> std::result::Result<(), String> {
    wait_for_nmx_controller_configured_with_recovery(
        nvue,
        node_id,
        NMX_CONTROLLER_CONFIGURED_TIMEOUT,
        NMX_CONTROLLER_CONFIGURED_POLL_DELAY,
        || async {
            switch
                .restart_cluster_app(NMX_CONTROLLER_APP_NAME)
                .await
                .map_err(|error| error.message)
        },
    )
    .await
}

/// Runs convergence and one eligible restart with caller-supplied timing.
async fn wait_for_nmx_controller_configured_with_recovery<Restart, RestartFuture>(
    nvue: &NvueClient,
    node_id: &str,
    timeout: Duration,
    poll_delay: Duration,
    restart: Restart,
) -> std::result::Result<(), String>
where
    Restart: FnOnce() -> RestartFuture,
    RestartFuture: Future<Output = std::result::Result<(), String>>,
{
    let initial_failure =
        match wait_for_nmx_controller_configured_with_timing(nvue, node_id, timeout, poll_delay)
            .await
        {
            Ok(()) => return Ok(()),
            Err(failure) if !failure.soft_reset_eligible => return Err(failure.message),
            Err(failure) => failure,
        };

    tracing::warn!(
        node = node_id,
        timeout_secs = timeout.as_secs(),
        "soft resetting nmx-controller after control-plane convergence timeout"
    );

    restart().await.map_err(|error| {
        format!(
            "failed to soft reset nmx-controller after convergence timeout: {error}; initial \
             failure: {}",
            initial_failure.message
        )
    })?;

    wait_for_nmx_controller_configured_with_timing(nvue, node_id, timeout, poll_delay)
        .await
        .map_err(|failure| {
            format!(
                "nmx-controller did not converge after soft reset: {}; initial failure: {}",
                failure.message, initial_failure.message
            )
        })
}

/// Runs the configured-state poll with caller-supplied timing.
///
/// Injectable timing keeps transition, retry, and timeout tests deterministic
/// without changing production retry policy.
async fn wait_for_nmx_controller_configured_with_timing(
    nvue: &NvueClient,
    node_id: &str,
    timeout: Duration,
    poll_delay: Duration,
) -> std::result::Result<(), NmxControllerConvergenceFailure> {
    let started_at = tokio::time::Instant::now();
    let deadline = started_at + timeout;
    let expected_state = NmxControlPlaneState::Configured.as_str();

    let mut poll = 0_u32;
    let mut soft_reset_eligible = false;

    let last_observation = loop {
        let observation = match nvue
            .get_cluster_app(NMX_CONTROLLER_APP_NAME, NVUE_DEFAULT_TIMEOUT)
            .await
        {
            Ok(app_status) if app_status.is_control_plane_configured() => {
                tracing::info!(
                    node = node_id,
                    poll,
                    elapsed_secs = started_at.elapsed().as_secs(),
                    control_plane_state = expected_state,
                    "nmx-controller control plane configured"
                );

                return Ok(());
            }
            Ok(app_status) => {
                let reported_control_plane_state = app_status
                    .addition_info
                    .as_deref()
                    .map(str::trim)
                    .filter(|state| !state.is_empty());

                soft_reset_eligible |= reported_control_plane_state.is_some();

                let control_plane_state = reported_control_plane_state.unwrap_or("<missing>");

                let status = app_status.status.as_deref().unwrap_or("<missing>");

                let reason = app_status.reason.as_deref().unwrap_or("<missing>");

                tracing::debug!(
                    node = node_id,
                    poll,
                    control_plane_state,
                    status,
                    reason,
                    expected_state,
                    "waiting for nmx-controller control-plane convergence"
                );

                format!(
                    "control-plane state '{control_plane_state}', status '{status}', reason '{reason}'"
                )
            }
            Err(error) => {
                tracing::warn!(
                    node = node_id,
                    poll,
                    error = %error,
                    expected_state,
                    "failed to read nmx-controller control-plane state"
                );

                format!("failed to read nmx-controller state: {error}")
            }
        };

        let now = tokio::time::Instant::now();

        if now >= deadline {
            break observation;
        }

        poll += 1;
        tokio::time::sleep(poll_delay.min(deadline.saturating_duration_since(now))).await;
    };

    Err(NmxControllerConvergenceFailure {
        message: format!(
            "nmx-controller did not reach {expected_state} within {} seconds; last observation: \
             {last_observation}",
            timeout.as_secs()
        ),
        soft_reset_eligible,
    })
}

/// Counts the distinct switch trays in NMX Controller's fabric topology.
///
/// Switch ASICs are grouped by chassis serial and tray index. Returns `None`
/// when the topology cannot be read or a switch has no usable identity, because
/// the count then cannot show that a tray is missing.
async fn discovered_switch_tray_count(client: &mut dyn Nmxc, gateway_id: &str) -> Option<usize> {
    use crate::libnmxc::nmxc_model::device_topo_info::Device;

    let topology = tokio::time::timeout(
        NMX_SWITCH_DISCOVERY_READ_TIMEOUT,
        client.get_topology_info(gateway_id),
    )
    .await
    .ok()?
    .ok()?;

    let mut trays = HashSet::new();

    for device in &topology.device_topo_info {
        if let Some(Device::SwitchTopoInfo(switch)) = device.device.as_ref() {
            trays.insert(observations::observation_identity(switch.loc.as_ref())?);
        }
    }

    Some(trays.len())
}

/// Restarts NMX Controller once when it is configured without every switch tray.
///
/// A controller that starts while some trays are unreachable finishes
/// initialization without them, reports `CONTROL_PLANE_STATE_CONFIGURED`, and
/// does not rediscover them when they return. Matching static config leaves
/// that state unchanged, so reconciliation would otherwise complete with part
/// of the fabric unmanaged. An unreadable count is inconclusive and never
/// triggers a restart. After the restart, discovery is polled until every
/// tray is present or `discovery_timeout` elapses. The restart was triggered
/// by an observed shortage, so only an observed complete count is success: a
/// failed read never hides an earlier shortage. The deadline bounds each read
/// as well as the loop, so no count observed after it can decide the result.
///
/// A cancelled job never starts the restart: shutdown can abort the worker
/// between the stop and the start, which would leave NMX-C stopped.
#[allow(clippy::too_many_arguments)]
async fn ensure_switch_trays_discovered<
    Count,
    CountFuture,
    Restart,
    RestartFuture,
    Wait,
    WaitFuture,
>(
    node_id: &str,
    expected_trays: usize,
    discovery_timeout: Duration,
    poll_delay: Duration,
    cancellation: &CancellationToken,
    mut discovered_trays: Count,
    restart: Restart,
    wait_configured: Wait,
) -> std::result::Result<(), String>
where
    Count: FnMut() -> CountFuture,
    CountFuture: Future<Output = Option<usize>>,
    Restart: FnOnce() -> RestartFuture,
    RestartFuture: Future<Output = std::result::Result<(), String>>,
    Wait: FnOnce() -> WaitFuture,
    WaitFuture: Future<Output = std::result::Result<(), String>>,
{
    let initial = match discovered_trays().await {
        Some(count) if count < expected_trays => count,
        _ => return Ok(()),
    };

    tracing::warn!(
        node = node_id,
        discovered_trays = initial,
        expected_trays,
        "nmx-controller is configured without every switch tray; restarting it"
    );

    if cancellation.is_cancelled() {
        return Err(format!(
            "job was cancelled before nmx-controller could be restarted; it discovered \
             {initial} of {expected_trays} switch trays"
        ));
    }

    restart().await.map_err(|error| {
        format!(
            "failed to restart nmx-controller after it discovered {initial} of \
             {expected_trays} switch trays: {error}"
        )
    })?;

    wait_configured().await?;

    let deadline = tokio::time::Instant::now() + discovery_timeout;

    // Last readable count since the restart. A later failed read keeps it.
    let mut last_readable = None;

    loop {
        let Ok(observed) = tokio::time::timeout_at(deadline, discovered_trays()).await else {
            break;
        };

        match observed {
            Some(count) if count >= expected_trays => {
                tracing::info!(
                    node = node_id,
                    expected_trays,
                    "nmx-controller discovered every switch tray after restart"
                );

                return Ok(());
            }
            Some(count) => last_readable = Some(count),
            None => {}
        }

        let now = tokio::time::Instant::now();

        if now >= deadline {
            break;
        }

        tokio::time::sleep(poll_delay.min(deadline.saturating_duration_since(now))).await;
    }

    Err(match last_readable {
        Some(count) => format!(
            "nmx-controller discovered {count} of {expected_trays} switch trays after restart \
             (before restart: {initial})"
        ),
        None => format!(
            "could not read switch discovery after nmx-controller restart (before restart: \
             {initial} of {expected_trays} switch trays)"
        ),
    })
}

/// Restarts NMX Controller and starts it again when a failed restart stops it.
///
/// A restart is a stop followed by a start. The discovery restart acts on a
/// controller that was running, so a failed start would leave it worse than
/// before the request. A stop whose wait timed out is not cancelled and can
/// still complete on the switch, so after a failure the app state is watched
/// for `settle_timeout`. The first read that shows the app stopped gets one
/// start attempt. The restart error is always returned, with what was
/// observed appended, including when the app was still running at the end.
async fn restart_nmx_controller_restoring_start<
    Restart,
    RestartFuture,
    Stopped,
    StoppedFuture,
    Start,
    StartFuture,
>(
    node_id: &str,
    settle_timeout: Duration,
    poll_delay: Duration,
    restart: Restart,
    mut app_stopped: Stopped,
    start: Start,
) -> std::result::Result<(), String>
where
    Restart: FnOnce() -> RestartFuture,
    RestartFuture: Future<Output = std::result::Result<(), String>>,
    Stopped: FnMut() -> StoppedFuture,
    StoppedFuture: Future<Output = std::result::Result<bool, String>>,
    Start: FnOnce() -> StartFuture,
    StartFuture: Future<Output = std::result::Result<(), String>>,
{
    let Err(restart_error) = restart().await else {
        return Ok(());
    };

    let deadline = tokio::time::Instant::now() + settle_timeout;

    let restoration = loop {
        let observed = app_stopped().await;

        if let Ok(true) = observed {
            break match start().await {
                Ok(()) => "nmx-controller was left stopped and has been started again".to_owned(),
                Err(error) => {
                    format!("nmx-controller is stopped and could not be started: {error}")
                }
            };
        }

        let now = tokio::time::Instant::now();

        if now >= deadline {
            break match observed {
                Ok(_) => format!(
                    "nmx-controller was still running {}s after the failure; a stop that timed \
                     out may still stop it",
                    settle_timeout.as_secs()
                ),
                Err(error) => {
                    format!("could not read nmx-controller state after the failure: {error}")
                }
            };
        }

        tokio::time::sleep(poll_delay.min(deadline.saturating_duration_since(now))).await;
    };

    tracing::warn!(
        node = node_id,
        error = %restart_error,
        restoration = %restoration,
        "nmx-controller restart failed"
    );

    Err(format!("{restart_error}; {restoration}"))
}

/// Runs `operation` as its own task and waits for it.
///
/// Shutdown aborts a job's worker after its drain deadline. Aborting drops the
/// worker's futures, but not a spawned task, so an NMX Controller restart run
/// here still sends `@start` (or restores the controller) after `@stop` was
/// accepted. The task stays bounded by its own NVUE timeouts and settle window.
async fn run_detached<Operation>(operation: Operation) -> std::result::Result<(), String>
where
    Operation: Future<Output = std::result::Result<(), String>> + Send + 'static,
{
    use tracing::Instrument as _;

    tokio::spawn(operation.instrument(tracing::Span::current()))
        .await
        .map_err(|error| format!("nmx-controller restart task did not complete: {error}"))?
}

/// Sets one switch's cluster state with TLS resolved from the request domain.
///
/// This cannot call the legacy batch helper because that helper has no
/// request-domain parameter and would resolve switch TLS using process defaults.
async fn set_scale_up_fabric_state_for_device(
    service: &RackManagerServiceImpl,
    device: rm::NodeInfo,
    enabled: bool,
    request_domain: Option<&str>,
) -> rm::NodeOperationResult {
    let node_id = device.node_id.clone();

    let switch = match service
        .build_ephemeral_switch(&device, request_domain)
        .await
    {
        Ok(ephemeral) => ephemeral.switch,
        Err(error) => {
            return rm::NodeOperationResult {
                node_id,
                status: rm::ReturnCode::Failure.into(),
                error_message: error.message,
            };
        }
    };

    match switch.set_cluster_state(enabled).await {
        Ok(()) => rm::NodeOperationResult {
            node_id,
            status: rm::ReturnCode::Success.into(),
            error_message: String::new(),
        },
        Err(error) => rm::NodeOperationResult {
            node_id,
            status: rm::ReturnCode::Failure.into(),
            error_message: error.message,
        },
    }
}

/// Reads the primary's external gRPC manager setting before configuration.
///
/// Used to snapshot the primary before V2 opens the port so the job rollback can
/// return it to the pre-request state. An unreadable state selects disabled as
/// the best-effort rollback target; it does not establish that the port is closed.
async fn read_external_grpc_enabled(
    switch: &dyn SwitchScaleUpManagement,
    switch_target: &str,
) -> bool {
    match switch
        .check_grpc_status(NMX_CONTROLLER_APP_NAME, switch_target)
        .await
    {
        Ok(status) => status
            .get("summary")
            .and_then(|summary| summary.get("grpc_enabled"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        Err(error) => {
            tracing::warn!(
                switch_target,
                error = %error.message,
                "failed to read external-client gRPC state; using disabled as the rollback target"
            );

            false
        }
    }
}

/// Restores the primary's external-client gRPC exposure to `was_enabled` during
/// V2 job rollback.
///
/// Best-effort: a failure is recorded in `rollback_errors` (which the caller
/// appends to the job failure) rather than propagated, because the switch is
/// frequently unreachable exactly when rollback runs. Unlike the V1
/// `rollback_external_grpc` helper, which always disables, this targets the
/// snapshotted pre-request state: a job that failed after reconciling an
/// already-exposed fabric must not needlessly close a port that was legitimately
/// open beforehand, while a job that opened the port from a closed state still
/// tears it back down (`was_enabled == false`).
async fn restore_primary_external_grpc(
    switch: &dyn SwitchScaleUpManagement,
    node_id: &str,
    was_enabled: bool,
    rollback_errors: &mut Vec<String>,
) {
    if let Err(error) = switch
        .enable_grpc_for_external_clients(NMX_CONTROLLER_APP_NAME, was_enabled)
        .await
    {
        rollback_errors.push(format!("{node_id} external gRPC state: {}", error.message));
    }
}

/// Reads topology and all requested static-config files from NMX Controller.
///
/// The fabric-manager and system-manager files are always included. The topology
/// key is returned separately; remaining entries are sorted for stable status
/// responses and job results.
async fn read_nmx_fabric_config(
    client: &mut dyn Nmxc,
    extra_config_files: &[&str],
    gateway_id: &str,
) -> std::result::Result<(String, Vec<rm::ScaleUpFabricStaticConfig>), String> {
    let mut config_file_names = vec![NMX_C_FM_CONFIG_FILE, NMX_C_SM_CONFIG_FILE];

    for &config_file_name in extra_config_files {
        if !config_file_names.contains(&config_file_name) {
            config_file_names.push(config_file_name);
        }
    }

    let response = client
        .get_static_config_files(&config_file_names, gateway_id)
        .await
        .map_err(|error| format!("failed to read NMX Controller static config: {error}"))?;

    let values = static_config_file_values(&response);

    let topology_type = values
        .iter()
        .find(|value| {
            value.config_file_name == NMX_C_FM_CONFIG_FILE && value.key == NMX_C_TOPOLOGY_KEY
        })
        .map(|value| value.value.clone())
        .ok_or_else(|| "NMX Controller topology is missing from static config".to_string())?;

    let mut extra_static_configs: Vec<rm::ScaleUpFabricStaticConfig> = values
        .into_iter()
        .filter(|value| {
            value.config_file_name != NMX_C_FM_CONFIG_FILE || value.key != NMX_C_TOPOLOGY_KEY
        })
        .map(|value| rm::ScaleUpFabricStaticConfig {
            config_file_name: value.config_file_name,
            key: value.key,
            value: value.value,
        })
        .collect();

    extra_static_configs.sort_unstable_by(|left, right| {
        (&left.config_file_name, &left.key).cmp(&(&right.config_file_name, &right.key))
    });

    Ok((topology_type, extra_static_configs))
}

/// Normalizes and validates desired fabric configuration before any mutation.
///
/// Topology owns the fabric-manager topology key, so callers cannot also supply
/// it as an extra static-config entry. Each remaining file/key pair is unique.
fn validate_scale_up_fabric_config(
    mut config: rm_v2::ScaleUpFabricConfig,
) -> std::result::Result<rm_v2::ScaleUpFabricConfig, tonic::Status> {
    let topology_type = config.topology_type.trim().to_owned();

    if topology_type.is_empty() {
        return Err(tonic::Status::invalid_argument(
            "config.topology_type is required",
        ));
    }

    if topology_type == NMX_TOPOLOGY_UNKNOWN {
        return Err(tonic::Status::invalid_argument(
            "config.topology_type must identify a configured topology",
        ));
    }

    config.topology_type = topology_type;

    validate_static_config_value(&config.topology_type).map_err(|error| {
        tonic::Status::invalid_argument(format!("config.topology_type: {error}"))
    })?;

    // The API accepts `ha_config`, but reconciliation cannot yet configure an HA
    // cluster. Reject it here, before any switch write, instead of ignoring it.
    if let Some(ha_config) = &config.ha_config {
        let strategy = rm::HaSelectionStrategy::try_from(ha_config.selection_strategy).ok();

        if matches!(strategy, None | Some(rm::HaSelectionStrategy::Unspecified)) {
            return Err(tonic::Status::invalid_argument(
                "config.ha_config.selection_strategy must name a supported strategy",
            ));
        }

        if !(NMX_C_HA_MIN_SIZE..=NMX_C_HA_MAX_SIZE).contains(&ha_config.size) {
            return Err(tonic::Status::invalid_argument(format!(
                "config.ha_config.size must be {NMX_C_HA_MIN_SIZE} to {NMX_C_HA_MAX_SIZE}; got {}",
                ha_config.size
            )));
        }

        return Err(tonic::Status::unimplemented(
            "config.ha_config is not supported yet: NMX-C HA configuration is not implemented",
        ));
    }

    let mut keys = HashSet::with_capacity(config.extra_static_configs.len());

    for (index, entry) in config.extra_static_configs.iter_mut().enumerate() {
        entry.config_file_name = entry.config_file_name.trim().to_owned();
        entry.key = entry.key.trim().to_owned();
        entry.value = entry.value.trim().to_owned();

        if entry.config_file_name.is_empty() || entry.key.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "extra static config file names and keys must be non-empty",
            ));
        }

        if entry.config_file_name == NMX_C_FM_CONFIG_FILE && entry.key == NMX_C_TOPOLOGY_KEY {
            return Err(tonic::Status::invalid_argument(format!(
                "extra static config {NMX_C_FM_CONFIG_FILE}/{NMX_C_TOPOLOGY_KEY} conflicts with config.topology_type"
            )));
        }

        // The controller sink accepts only validated entries, so reject here to
        // fail admission instead of partway through a multi-entry write. Locate
        // the entry by index: the name and key have just failed validation, so
        // repeating them would put unvetted text in the error and the logs.
        validate_static_config_key(&entry.config_file_name, &entry.key).map_err(|error| {
            tonic::Status::invalid_argument(format!(
                "config.extra_static_configs[{index}]: {error}"
            ))
        })?;

        validate_static_config_value(&entry.value).map_err(|error| {
            tonic::Status::invalid_argument(format!(
                "config.extra_static_configs[{index}].value: {error}"
            ))
        })?;

        let key = (entry.config_file_name.clone(), entry.key.clone());

        if !keys.insert(key) {
            return Err(tonic::Status::invalid_argument(format!(
                "duplicate extra static config {}/{}",
                entry.config_file_name, entry.key
            )));
        }
    }

    Ok(config)
}

/// Adds descriptor-backed FM config from the selected primary, then validates it.
fn validate_primary_scale_up_fabric_config(
    primary: &mut rm::NodeInfo,
    mut config: rm_v2::ScaleUpFabricConfig,
) -> std::result::Result<rm_v2::ScaleUpFabricConfig, tonic::Status> {
    let optional_configs =
        optional_configs::OptionalNodeConfigs::take_from(primary.node_descriptor.as_mut());

    config
        .extra_static_configs
        .extend(optional_configs.into_static_configs());

    validate_scale_up_fabric_config(config)
}

/// Resolves one observed primary and rejects fabric state with multiple enabled
/// switches because no authoritative NMX Controller config source exists in that
/// state.
fn observed_primary_index<'a>(
    switches: impl IntoIterator<Item = &'a rm::ScaleUpFabricSwitchStatus>,
) -> std::result::Result<Option<usize>, String> {
    let enabled: Vec<(usize, &str)> = switches
        .into_iter()
        .enumerate()
        .filter(|(_, entry)| entry.enabled)
        .map(|(index, entry)| (index, entry.node_id.as_str()))
        .collect();

    match enabled.as_slice() {
        [] => Ok(None),
        [(index, _)] => Ok(Some(*index)),
        _ => Err(format!(
            "multiple switches report scale-up fabric enabled: {}",
            enabled
                .iter()
                .map(|(_, node_id)| *node_id)
                .collect::<Vec<_>>()
                .join(", ")
        )),
    }
}

/// Verifies that final fabric status matches the resolved primary and every
/// requested desired-state value before the reconciliation job completes.
fn validate_reconciled_scale_up_fabric_status(
    status: &rm::ScaleUpFabricStatus,
    primary_node_id: &str,
    config: &rm_v2::ScaleUpFabricConfig,
) -> std::result::Result<(), String> {
    if let Some(entry) = status
        .switches
        .iter()
        .find(|entry| !entry.error_message.is_empty())
    {
        return Err(format!(
            "failed to verify switch '{}': {}",
            entry.node_id, entry.error_message
        ));
    }

    if status.topology_type != config.topology_type {
        return Err(format!(
            "NMX Controller topology readback mismatch: expected '{}', observed '{}'",
            config.topology_type, status.topology_type
        ));
    }

    let primary = status
        .switches
        .iter()
        .find(|entry| entry.node_id == primary_node_id)
        .ok_or_else(|| format!("primary switch '{primary_node_id}' is missing from readback"))?;

    if !primary.enabled {
        return Err(format!("primary switch '{primary_node_id}' is not enabled"));
    }

    if let Some(entry) = status
        .switches
        .iter()
        .find(|entry| entry.node_id != primary_node_id && entry.enabled)
    {
        return Err(format!(
            "non-primary switch '{}' remains enabled",
            entry.node_id
        ));
    }

    for desired in &config.extra_static_configs {
        let observed = status.extra_static_configs.iter().find(|observed| {
            observed.config_file_name == desired.config_file_name && observed.key == desired.key
        });

        if observed.map(|entry| entry.value.as_str()) != Some(desired.value.as_str()) {
            return Err(format!(
                "NMX Controller static config readback mismatch for {}/{}",
                desired.config_file_name, desired.key
            ));
        }
    }

    Ok(())
}

// ── Declarative NVLink fabric RPC handlers ───────────────────────────

impl RackManagerServiceImpl {
    /// Validates every switch identity and its request-scoped TLS configuration
    /// before a reconciliation job can mutate fabric state.
    async fn validate_scale_up_fabric_nodes(
        &self,
        nodes: &[rm::NodeInfo],
        request_domain: Option<&str>,
    ) -> std::result::Result<(), tonic::Status> {
        let mut node_ids = HashSet::with_capacity(nodes.len());

        for node in nodes {
            if !node_ids.insert(node.node_id.as_str()) {
                return Err(tonic::Status::invalid_argument(format!(
                    "duplicate switch node_id '{}'",
                    node.node_id
                )));
            }
        }

        let validations = join_all(
            nodes
                .iter()
                .map(|node| self.build_ephemeral_switch(node, request_domain)),
        )
        .await;

        let mut node_ips = HashSet::with_capacity(nodes.len());

        for (node, validation) in nodes.iter().zip(validations) {
            let switch = validation.map_err(|error| {
                tonic::Status::invalid_argument(format!(
                    "invalid switch '{}': {}",
                    node.node_id, error.message
                ))
            })?;

            if !node_ips.insert(switch.target_ip) {
                return Err(tonic::Status::invalid_argument(format!(
                    "nodes contains duplicate host endpoint IP address {}",
                    switch.target_ip
                )));
            }
        }

        Ok(())
    }

    /// Reads and logs the current NVOS version without affecting reconciliation.
    async fn log_nvos_version(&self, node: &rm::NodeInfo, request_domain: Option<&str>) {
        let prepared_switch = match self.build_ephemeral_switch(node, request_domain).await {
            Ok(prepared_switch) => prepared_switch,
            Err(error) => {
                tracing::warn!(
                    node = %node.node_id,
                    error = %error.message,
                    "failed to prepare switch for NVOS version read"
                );

                return;
            }
        };

        let Some(switch) = prepared_switch.switch.as_switch_gb200() else {
            tracing::warn!(
                node = %node.node_id,
                "switch does not support NVOS version read"
            );

            return;
        };

        match switch.get_normalized_system_image_state().await {
            Ok(state) if !state.current_build_id.is_empty() => {
                tracing::info!(
                    node = %node.node_id,
                    nvos_version = %state.current_build_id,
                    "read switch NVOS version"
                );
            }
            Ok(_) => {
                tracing::warn!(
                    node = %node.node_id,
                    "switch did not report an NVOS version"
                );
            }
            Err(error) => {
                tracing::warn!(
                    node = %node.node_id,
                    error = %error.message,
                    "failed to read switch NVOS version"
                );
            }
        }
    }

    /// Selects the requested primary, or deterministically selects the lowest tray.
    ///
    /// Reading every tray prevents a transient failure from silently changing the
    /// selected primary during a later reconciliation request.
    async fn select_scale_up_fabric_primary(
        &self,
        nodes: &[rm::NodeInfo],
        primary_node_id: Option<&str>,
        request_domain: Option<&str>,
    ) -> std::result::Result<rm::NodeInfo, tonic::Status> {
        if let Some(id) = primary_node_id.filter(|id| !id.is_empty()) {
            return nodes
                .iter()
                .find(|node| node.node_id == id)
                .cloned()
                .ok_or_else(|| {
                    tonic::Status::invalid_argument(format!(
                        "primary_switch_node_id '{id}' is not present in nodes"
                    ))
                });
        }

        if let [node] = nodes {
            return Ok(node.clone());
        }

        // Node ID provides a stable tie-break when two switches report one tray.
        let primary = self
            .lowest_tray_index_node(nodes, request_domain)
            .await
            .map_err(tonic::Status::failed_precondition)?;

        tracing::info!(primary = %primary.node_id, "selected primary by lowest tray index");

        Ok(primary)
    }

    /// Returns the switch at the lowest rack position after every switch reports
    /// a tray index using the request's TLS domain.
    async fn lowest_tray_index_node(
        &self,
        nodes: &[rm::NodeInfo],
        request_domain: Option<&str>,
    ) -> std::result::Result<rm::NodeInfo, String> {
        let tray_reads = join_all(nodes.iter().map(|node| async move {
            let ephemeral = self
                .build_ephemeral_switch(node, request_domain)
                .await
                .map_err(|error| {
                    format!(
                        "switch '{}': failed to prepare: {}",
                        node.node_id, error.message
                    )
                })?;

            let nvue = ephemeral
                .switch
                .nvue_client()
                .ok_or_else(|| format!("switch '{}': NVUE client is unavailable", node.node_id))?;

            let location = nvue
                .get_chassis_location(NVUE_DEFAULT_TIMEOUT)
                .await
                .map_err(|error| {
                    format!(
                        "switch '{}': failed to read tray index: {}",
                        node.node_id, error
                    )
                })?;

            let tray_index = location.tray_index.as_deref().unwrap_or_default();

            let tray_index = tray_index
                .parse::<u32>()
                .map_err(|_| format!("switch '{}': tray index is invalid", node.node_id))?;

            Ok::<_, String>((tray_index, node))
        }))
        .await;

        let positions: Vec<(u32, &rm::NodeInfo)> = tray_reads
            .into_iter()
            .collect::<std::result::Result<_, _>>()?;

        positions
            .into_iter()
            .min_by(|(left_tray, left), (right_tray, right)| {
                (left_tray, &left.node_id).cmp(&(right_tray, &right.node_id))
            })
            .map(|(_, node)| node.clone())
            .ok_or_else(|| "nodes is empty".to_string())
    }

    /// Runs V2 in mutation-safe order: snapshot, select, disable non-primary
    /// switches, enforce primary security, reconcile, then verify. Failures
    /// after mutation restore the snapshotted switch state.
    async fn run_configure_scale_up_fabric_manager_v2_job(
        &self,
        job: RmsJobHandle,
        nodes: Vec<rm::NodeInfo>,
        primary_node_id: Option<String>,
        config: rm_v2::ScaleUpFabricConfig,
        request_domain: Option<String>,
    ) {
        let request_domain = request_domain.as_deref();

        job.progress("Snapshotting scale-up fabric switch state");

        let snapshots = join_all(nodes.iter().map(|node| async {
            let ((status, _), ()) = tokio::join!(
                self.read_switch(node, request_domain),
                self.log_nvos_version(node, request_domain),
            );

            if status.error_message.is_empty() {
                Ok(SwitchSnapshot {
                    node: node.clone(),
                    enabled: status.enabled,
                    node_ip: None,
                })
            } else {
                Err(format!("{}: {}", node.node_id, status.error_message))
            }
        }))
        .await
        .into_iter()
        .collect::<std::result::Result<Vec<_>, String>>();

        let snapshots = match snapshots {
            Ok(snapshots) => snapshots,
            Err(message) => {
                job.fail(JobFailure::new(
                    JobError::Other,
                    format!("failed to snapshot switch state: {message}"),
                ));

                return;
            }
        };

        job.progress("Selecting scale-up fabric primary switch");

        let mut primary = match self
            .select_scale_up_fabric_primary(&nodes, primary_node_id.as_deref(), request_domain)
            .await
        {
            Ok(primary) => primary,
            Err(error) => {
                job.fail(JobFailure::new(
                    JobError::Other,
                    format!("failed to select primary switch: {}", error.message()),
                ));

                return;
            }
        };

        // Only the selected primary contributes descriptor-backed static config.
        // Merge it before switch mutation so duplicate keys fail without
        // changing switch state.
        let config = match validate_primary_scale_up_fabric_config(&mut primary, config) {
            Ok(config) => config,
            Err(error) => {
                job.fail(JobFailure::new(
                    JobError::InvalidArgument,
                    format!(
                        "invalid scale-up fabric configuration for primary switch '{}': {}",
                        primary.node_id,
                        error.message()
                    ),
                ));

                return;
            }
        };

        let node_type = match normalize_node_info(&mut primary) {
            Ok(node_type) => node_type,
            Err(error) => {
                job.fail(JobFailure::new(
                    JobError::Other,
                    format!(
                        "failed to resolve primary switch '{}': {error}",
                        primary.node_id
                    ),
                ));

                return;
            }
        };

        let desired_node_ips = match get_node_ips_for_request(node_type, &nodes, self.insecure_bmc)
        {
            Ok(addresses) => addresses,
            Err(message) => {
                job.fail(JobFailure::new(JobError::Other, message));

                return;
            }
        };

        let configure_secondary_interface = desired_node_ips
            .as_ref()
            .is_some_and(|addresses| addresses.secondary.is_some());

        let snapshots = if desired_node_ips.is_some() {
            job.progress("Preparing node IP configuration");

            // Read live interface state for rollback before clearing enabled
            // non-selected switches or configuring the selected switch.
            let snapshots = join_all(snapshots.into_iter().map(|mut snapshot| async {
                let is_selected = snapshot.node.node_id == primary.node_id;

                if snapshot.enabled || is_selected {
                    snapshot.node_ip = Some(
                        prepare_node_ip_snapshot(
                            self,
                            &snapshot.node,
                            request_domain,
                            is_selected && configure_secondary_interface,
                        )
                        .await?,
                    );
                }

                Ok(snapshot)
            }))
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, String>>();

            match snapshots {
                Ok(snapshots) => snapshots,
                Err(message) => {
                    job.fail(JobFailure::new(JobError::Other, message));

                    return;
                }
            }
        } else {
            snapshots
        };

        let node_ip_update = match desired_node_ips.as_ref() {
            Some(desired_addresses) => {
                let Some(snapshot) = snapshots
                    .iter()
                    .find(|snapshot| snapshot.node.node_id == primary.node_id)
                    .and_then(|snapshot| snapshot.node_ip.as_ref())
                else {
                    job.fail(JobFailure::new(
                        JobError::Internal,
                        "selected switch node IP snapshot is missing",
                    ));

                    return;
                };

                Some((snapshot, desired_addresses))
            }
            None => None,
        };

        // Omitting secondary endpoints requests an empty list on supporting switches.
        let empty_secondary_addresses = ClusterNodeServerAddresses::new();

        // Captured before the security step opens the primary's external-client
        // gRPC port, and consumed by the failure rollback below. `None` until
        // the job reaches that step, so a failure before any exposure skips the
        // gRPC teardown entirely.
        let mut primary_external_grpc_snapshot: Option<bool> = None;

        let result: std::result::Result<String, JobFailure> = async {
            // Switches with node IP state need an ordered clear-and-disable.
            // Remaining non-selected switches use the normal disable path.
            if node_ip_update.is_some() {
                job.progress("Clearing node IP addresses from non-primary switches");

                for snapshot in snapshots
                    .iter()
                    .filter(|snapshot| snapshot.enabled && snapshot.node.node_id != primary.node_id)
                {
                    let node_ip = snapshot.node_ip.as_ref().ok_or_else(|| {
                        JobFailure::new(
                            JobError::Internal,
                            format!(
                                "node IP snapshot is missing for switch '{}'",
                                snapshot.node.node_id
                            ),
                        )
                    })?;

                    let switch = node_ip.prepared_switch.switch.as_switch_gb200().ok_or_else(
                        || {
                            JobFailure::new(
                                JobError::Internal,
                                "node IP target did not resolve to an NVIDIA switch",
                            )
                        },
                    )?;

                    switch
                        .clear_node_ips_and_disable_cluster(node_ip.capabilities)
                        .await
                        .map_err(|error| {
                            JobFailure::new(
                                JobError::Other,
                                format!(
                                    "failed to clear node IP addresses and disable switch '{}': {}",
                                    snapshot.node.node_id, error.message
                                ),
                            )
                        })?;
                }
            }

            job.progress("Disabling scale-up fabric on non-primary switches");

            let disable_results = join_all(
                snapshots
                    .iter()
                    .filter(|snapshot| {
                        snapshot.node.node_id != primary.node_id
                            && (node_ip_update.is_none() || !snapshot.enabled)
                    })
                    .map(|snapshot| {
                        set_scale_up_fabric_state_for_device(
                            self,
                            snapshot.node.clone(),
                            false,
                            request_domain,
                        )
                    }),
            )
            .await;

            if let Some(result) = disable_results
                .into_iter()
                .find(|result| result.status != rm::ReturnCode::Success as i32)
            {
                return Err(JobFailure::new(
                    JobError::Other,
                    format!(
                        "failed to disable scale-up fabric on switch '{}': {}",
                        result.node_id, result.error_message
                    ),
                ));
            }

            if let Some((snapshot, desired_addresses)) = &node_ip_update {
                // This path only runs for switch types requiring node IP
                // configuration. NVOS rejects that configuration while the
                // cluster is disabled, so enable the selected switch first.
                job.progress("Enabling selected switch for node IP configuration");

                snapshot
                    .prepared_switch
                    .switch
                    .set_cluster_state(true)
                    .await
                    .map_err(|error| {
                        JobFailure::new(
                            JobError::Other,
                            format!(
                                "failed to enable switch '{}' for node IP configuration: {}",
                                primary.node_id, error.message
                            ),
                        )
                    })?;

                job.progress("Configuring node IP addresses");

                let switch = snapshot
                    .prepared_switch
                    .switch
                    .as_switch_gb200()
                    .ok_or_else(|| {
                        JobFailure::new(
                            JobError::Internal,
                            "node IP target did not resolve to an NVIDIA switch",
                        )
                    })?;

                switch
                    .reconcile_node_ips(InterfaceType::Primary, &desired_addresses.primary)
                    .await
                    .map_err(|error| {
                        JobFailure::new(
                            JobError::Other,
                            format!(
                                "failed to configure node IP addresses on '{}': {}",
                                primary.node_id, error.message
                            ),
                        )
                    })?;

                if snapshot.capabilities.is_supported() {
                    let secondary = desired_addresses
                        .secondary
                        .as_ref()
                        .unwrap_or(&empty_secondary_addresses);

                    switch
                        .reconcile_node_ips(InterfaceType::Secondary, secondary)
                        .await
                        .map_err(|error| {
                            JobFailure::new(
                                JobError::Other,
                                format!(
                                    "failed to configure secondary node IP addresses on '{}': {}",
                                    primary.node_id, error.message
                                ),
                            )
                        })?;
                }
            }

            job.progress("Enforcing NMX Controller security on the primary switch");

            let prepared_switch_storage;

            let prepared_switch = if let Some((snapshot, _)) = &node_ip_update {
                &snapshot.prepared_switch
            } else {
                prepared_switch_storage = self
                    .build_ephemeral_switch(&primary, request_domain)
                    .await
                    .map_err(|error| {
                        JobFailure::new(
                            JobError::Other,
                            format!(
                                "failed to prepare primary switch '{}': {}",
                                primary.node_id, error.message
                            ),
                        )
                    })?;

                &prepared_switch_storage
            };

            let switch_target = prepared_switch.target_ip.to_string();

            // Snapshot the primary's external-client gRPC exposure before the
            // first step that can open it. Secure mode binds mTLS here via
            // `enforce_primary_nmx_controller_security`; insecure mode waits
            // until after `reconcile_scale_up_fabric_primary`, which enables
            // the port the same way V1 configure does. If a later step fails,
            // rollback restores this snapshot instead of leaving the port open
            // while reporting failure.
            primary_external_grpc_snapshot = Some(
                read_external_grpc_enabled(prepared_switch.switch.as_ref(), &switch_target).await,
            );

            if !self.switch_tls_roots.insecure_switch {
                self.enforce_primary_nmx_controller_security(
                    prepared_switch.switch.as_ref(),
                    &switch_target,
                    &prepared_switch.tls_server_name,
                    request_domain,
                    job.cancellation_token(),
                )
                .await
                .map_err(|error| {
                    JobFailure::new(
                        JobError::Other,
                        format!(
                            "failed to enforce NMX Controller security on primary switch '{}': {}",
                            primary.node_id, error.message
                        ),
                    )
                })?;
            }

            job.progress("Configuring NMX Controller and waiting for control-plane convergence");

            // Enabling for node IP configuration can expose gRPC before NMX-C
            // accepts Hello. Other switch paths preserve the single attempt.
            let retry_unavailable_hello = node_ip_update.is_some();

            self.reconcile_scale_up_fabric_primary(
                &primary,
                &config,
                request_domain,
                retry_unavailable_hello,
                nodes.len(),
                &job.cancellation_token(),
            )
            .await
            .map_err(|message| JobFailure::new(JobError::Other, message))?;

            // Idempotent insecure cleanup after topology reconciliation.
            if self.switch_tls_roots.insecure_switch {
                self.enforce_primary_nmx_controller_security(
                    prepared_switch.switch.as_ref(),
                    &switch_target,
                    &prepared_switch.tls_server_name,
                    request_domain,
                    job.cancellation_token(),
                )
                .await
                .map_err(|error| {
                    JobFailure::new(
                        JobError::Other,
                        format!(
                            "failed to enforce NMX Controller security on primary switch '{}': {}",
                            primary.node_id, error.message
                        ),
                    )
                })?;
            }

            job.progress("Reading back fabric status");

            let config_file_names = config
                .extra_static_configs
                .iter()
                .map(|entry| entry.config_file_name.as_str())
                .collect::<Vec<_>>();

            let status = self
                .read_scale_up_fabric_status(&nodes, request_domain, &config_file_names)
                .await
                .map_err(|(message, partial_status)| {
                    let failure = JobFailure::new(JobError::Other, message);

                    match serde_json::to_string(&partial_status) {
                        Ok(result_json) => failure.with_result_json(result_json),
                        Err(error) => {
                            tracing::warn!(
                                error = %error,
                                "failed to serialize partial scale-up fabric status"
                            );

                            failure
                        }
                    }
                })?;

            validate_reconciled_scale_up_fabric_status(&status, &primary.node_id, &config)
                .map_err(|message| JobFailure::new(JobError::Other, message))?;

            // Node IP verification still applies to VR NVL72 only (see
            // get_node_ips_for_request). Secondary/eth1 node IPs run only
            // when NVUE exposes `/cluster/node/secondary`. That probe ran
            // during snapshot preparation, including when the desired secondary
            // list is empty. A 404 skips secondary-address steps instead of
            // consulting an NVOS version
            // table; requesting secondary addresses on that image fails at
            // session init. The nv-bridge SDN report is not that probe: it
            // checks primary-server peers over SSH and still runs when the
            // secondary collection is absent.
            let mut sdn_fabric_state = None;

            if prepared_switch.switch.node_type() == NodeType::SwitchVrnvl72Nvidia {
                let fabric_switch = prepared_switch.switch.as_switch_gb200().ok_or_else(|| {
                    JobFailure::new(
                        JobError::Internal,
                        "primary switch target did not resolve to an NVIDIA switch",
                    )
                })?;

                let capabilities = node_ip_update
                    .as_ref()
                    .map(|(snapshot, _)| snapshot.capabilities);

                let secondary_requested = node_ip_update
                    .as_ref()
                    .is_some_and(|(_, addresses)| addresses.secondary.is_some());

                if secondary_requested && !capabilities.is_some_and(NvBridge::is_supported) {
                    return Err(JobFailure::new(
                        JobError::Other,
                        format!(
                            "NVBridge secondary cluster-node interface is not available on '{}': \
                             GET /nvue_v1/cluster/node/secondary returned 404",
                            primary.node_id
                        ),
                    ));
                }

                // Re-read node IPs after NMX-C reconciliation so later drift
                // cannot pass the job's final checks. The same read also
                // supplies the SDN fabric state check below with the peers
                // it must confirm.
                job.progress("Verifying node IP addresses");

                let primary_server_ips = fabric_switch
                    .get_node_ips(InterfaceType::Primary)
                    .await
                    .map_err(|error| {
                        JobFailure::new(
                            JobError::Other,
                            format!(
                                "failed to read primary-server addresses on '{}' for node IP \
                                 and SDN fabric state verification: {}",
                                primary.node_id, error.message
                            ),
                        )
                    })?;

                if let Some((_, expected_addresses)) = &node_ip_update
                    && primary_server_ips != expected_addresses.primary
                {
                    return Err(JobFailure::new(
                        JobError::Other,
                        format!(
                            "node IP addresses on '{}' did not match: expected \
                             {:?}, observed {primary_server_ips:?}",
                            primary.node_id, expected_addresses.primary
                        ),
                    ));
                }

                if capabilities.is_some_and(NvBridge::is_supported)
                    && let Some((_, expected_addresses)) = &node_ip_update
                {
                    let expected_secondary = expected_addresses
                        .secondary
                        .as_ref()
                        .unwrap_or(&empty_secondary_addresses);

                    let observed_secondary = fabric_switch
                        .get_node_ips(InterfaceType::Secondary)
                        .await
                        .map_err(|error| {
                            JobFailure::new(
                                JobError::Other,
                                format!(
                                    "failed to verify secondary node IP addresses on '{}': {}",
                                    primary.node_id, error.message
                                ),
                            )
                        })?;

                    if observed_secondary != *expected_secondary {
                        return Err(JobFailure::new(
                            JobError::Other,
                            format!(
                                "secondary node IP addresses on '{}' did not match: expected \
                                 {expected_secondary:?}, observed {observed_secondary:?}",
                                primary.node_id
                            ),
                        ));
                    }
                }

                // Non-blocking by design: the SSH-command chain this depends
                // on has no NVUE REST equivalent and no correlation to this
                // job's own trigger, so a failure here does not necessarily
                // mean the configuration is wrong. The outcome is reported
                // in sdn_fabric_state on the result rather than failing the
                // job, so a caller can act on it without an unproven check
                // holding veto power over configuration completion.
                job.progress("Verifying SDN fabric state");

                sdn_fabric_state = Some(
                    match fabric_switch.verify_sdn_fabric_state(&primary_server_ips).await {
                        Ok(()) => "ok".to_owned(),
                        Err(error) => {
                            tracing::warn!(
                                node = %primary.node_id,
                                error = %error.message,
                                "SDN fabric state verification failed; job proceeding without blocking"
                            );

                            error.message
                        }
                    },
                );
            }

            let mut result_value = serde_json::to_value(&status).map_err(|error| {
                JobFailure::new(
                    JobError::Internal,
                    format!("failed to convert scale-up fabric status to JSON: {error}"),
                )
            })?;

            if let Some(sdn_fabric_state) = sdn_fabric_state
                && let serde_json::Value::Object(map) = &mut result_value
            {
                map.insert("sdn_fabric_state".to_owned(), sdn_fabric_state.into());
            }

            serde_json::to_string(&result_value).map_err(|error| {
                JobFailure::new(
                    JobError::Internal,
                    format!("failed to serialize scale-up fabric status: {error}"),
                )
            })
        }
        .await;

        match result {
            Ok(result_json) => job.complete("Completed", result_json),
            Err(mut failure) => {
                job.progress("Restoring prior scale-up fabric switch state");

                let mut rollback_errors = Vec::new();

                // Restore node IPs while affected switches are enabled, then
                // restore the original enabled state across the full request.
                rollback_errors.extend(
                    join_all(
                        snapshots
                            .iter()
                            .filter(|snapshot| snapshot.node_ip.is_some())
                            .map(|snapshot| async {
                                let mut errors = Vec::new();

                                let node_ip = snapshot
                                    .node_ip
                                    .as_ref()
                                    .expect("filtered node IP snapshot");

                                let Some(switch) = node_ip.prepared_switch.switch.as_switch_gb200()
                                else {
                                    errors.push(format!(
                                        "{} node IP addresses: target did not resolve to an NVIDIA \
                                         switch",
                                        snapshot.node.node_id
                                    ));

                                    return errors;
                                };

                                // Node IP writes require an enabled cluster. This also covers a
                                // selected primary that was disabled in the original snapshot.
                                if let Err(error) = switch.set_cluster_state(true).await {
                                    errors.push(format!(
                                        "{} cluster state: {}",
                                        snapshot.node.node_id, error.message
                                    ));
                                }

                                if let Err(error) = switch
                                    .reconcile_node_ips(InterfaceType::Primary, &node_ip.node_ips)
                                    .await
                                {
                                    errors.push(format!(
                                        "{} node IP addresses: {}",
                                        snapshot.node.node_id, error.message
                                    ));
                                }

                                if let Some(secondary) = &node_ip.secondary_node_ips
                                    && let Err(error) = switch
                                        .reconcile_node_ips(InterfaceType::Secondary, secondary)
                                        .await
                                {
                                    errors.push(format!(
                                        "{} secondary node IP addresses: {}",
                                        snapshot.node.node_id, error.message
                                    ));
                                }

                                errors
                            }),
                    )
                    .await
                    .into_iter()
                    .flatten(),
                );

                // Restore the primary's external-client gRPC exposure to the
                // pre-mutation state captured before the security step. Only the
                // primary has its port opened by V2 (via
                // enforce_primary_nmx_controller_security and the reused V1
                // primary configure); the node-IP and cluster-state rollbacks
                // never touch it. Run this before the cluster-state restore below
                // so the primary is still cluster-enabled while the port toggles,
                // matching the V1 helper's teardown. `None` means the job failed
                // before any exposure, so there is nothing to undo.
                if let Some(was_enabled) = primary_external_grpc_snapshot {
                    match self.build_ephemeral_switch(&primary, request_domain).await {
                        Ok(ephemeral) => {
                            restore_primary_external_grpc(
                                ephemeral.switch.as_ref(),
                                &primary.node_id,
                                was_enabled,
                                &mut rollback_errors,
                            )
                            .await;
                        }
                        Err(error) => rollback_errors.push(format!(
                            "{} external gRPC state: failed to prepare switch: {}",
                            primary.node_id, error.message
                        )),
                    }
                }

                rollback_errors.extend(
                    join_all(snapshots.iter().map(|snapshot| async {
                        let result = set_scale_up_fabric_state_for_device(
                            self,
                            snapshot.node.clone(),
                            snapshot.enabled,
                            request_domain,
                        )
                        .await;

                        (result.status != rm::ReturnCode::Success as i32)
                            .then(|| format!("{}: {}", snapshot.node.node_id, result.error_message))
                    }))
                    .await
                    .into_iter()
                    .flatten(),
                );

                if !rollback_errors.is_empty() {
                    failure.message.push_str(&format!(
                        "; switch state rollback incomplete: {}",
                        rollback_errors.join("; ")
                    ));
                }

                job.fail(failure);
            }
        };
    }

    /// Builds a failed response, optionally retaining partial fabric status.
    fn get_scale_up_fabric_status_failure(
        message: &str,
        fabric_status: Option<rm::ScaleUpFabricStatus>,
    ) -> rm::GetScaleUpFabricStatusResponse {
        rm::GetScaleUpFabricStatusResponse {
            status: rm::ReturnCode::Failure.into(),
            fabric_status,
            error_message: message.to_string(),
        }
    }

    /// Declaratively reconcile the NVLink scale-up fabric across the supplied
    /// switches. Validates the request and starts an async job that drives the
    /// fabric toward the desired configuration. The job completes only after
    /// NMX Controller reports `CONTROL_PLANE_STATE_CONFIGURED`, keeping the
    /// potentially long convergence wait outside the initiating RPC. Every
    /// supplied switch is reserved through reconciliation and rollback. Returns
    /// a job ID for `GetJobStatus`.
    /// Layout requests discover and plan all groups before coordinated job admission.
    /// Without a layout, all IDs and types are validated before recognized
    /// non-switch nodes are excluded from endpoint validation and configuration.
    pub(crate) async fn handle_configure_scale_up_fabric_manager_v2(
        &self,
        req: tonic::Request<rm_v2::ConfigureScaleUpFabricManagerRequest>,
    ) -> std::result::Result<
        tonic::Response<rm_v2::ConfigureScaleUpFabricManagerResponse>,
        tonic::Status,
    > {
        let r = req.into_inner();

        if r.layout.is_some() {
            return self.handle_configure_fabric_layout(r).await;
        }

        let nodes: Vec<rm::NodeInfo> = r.nodes.map(|ns| ns.nodes).unwrap_or_default();

        let types = inventory::validate(&nodes)?;

        // Filtering must not hide duplicate IDs or unresolved node types.
        // Ignored nodes need no endpoints and receive no device reads or writes.
        let nodes: Vec<_> = nodes
            .into_iter()
            .zip(types)
            .filter_map(|(node, node_type)| (node_type.kind() == NodeKind::Switch).then_some(node))
            .collect();

        if nodes.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "nodes is required and must contain at least one switch",
            ));
        }

        let config = r
            .config
            .ok_or_else(|| tonic::Status::invalid_argument("config is required"))?;

        let config = validate_scale_up_fabric_config(config)?;
        let request_domain = r.domain.as_deref();

        self.validate_scale_up_fabric_nodes(&nodes, request_domain)
            .await?;

        // Job records require a node at admission. The job repeats selection
        // after state snapshotting, immediately before any mutation.
        let job_primary = self
            .select_scale_up_fabric_primary(
                &nodes,
                r.primary_switch_node_id.as_deref(),
                request_domain,
            )
            .await?;

        let scopes = self
            .collect_scale_up_fabric_scopes(&nodes, request_domain)
            .await?;

        // The worker holds every switch alias until reconciliation or compensation ends.
        let pending = self
            .job_tracker
            .create_scoped_job(
                &job_primary.rack_id,
                &job_primary.node_id,
                JobType::ConfigureScaleUpFabricManagerV2,
                scopes.clone(),
            )
            .map_err(|failure| match job_error_of(&failure.error) {
                // A busy primary is a caller-visible precondition, not a bug:
                // surface the refusal with the job that owns the node.
                JobError::UpdateInProgress => tonic::Status::failed_precondition(failure.message),
                _ => tonic::Status::internal(failure.message),
            })?;

        if let Err(error) = require_no_fabric_operation(self.fabric_operations.as_ref(), &scopes) {
            let job_error = if error.code == ErrorCode::AlreadyExists {
                JobError::UpdateInProgress
            } else {
                JobError::Internal
            };

            pending.fail(JobFailure::new(job_error, error.message.clone()));
            return Err(tonic::Status::failed_precondition(error.message));
        }

        let job_id = pending.id().to_string();

        let service = self.clone();
        let request_domain = r.domain.clone();
        self.job_tracker
            .spawn_job(pending, move |job: RmsJobHandle| async move {
                service
                    .run_configure_scale_up_fabric_manager_v2_job(
                        job,
                        nodes,
                        r.primary_switch_node_id,
                        config,
                        request_domain,
                    )
                    .await;
            })
            .detach();

        Ok(tonic::Response::new(
            rm_v2::ConfigureScaleUpFabricManagerResponse {
                job_id,
                selected_fabrics: Vec::new(),
            },
        ))
    }

    /// Collects all switch aliases concurrently before job admission.
    ///
    /// Every read finishes before results or errors are consumed in request order.
    /// Failed identity reads retain known aliases; this step does not reserve or
    /// mutate switches.
    async fn collect_scale_up_fabric_scopes(
        &self,
        nodes: &[rm::NodeInfo],
        request_domain: Option<&str>,
    ) -> std::result::Result<Vec<JobScope>, tonic::Status> {
        let results = join_all(nodes.iter().map(|node| async move {
            // Retain supplied BMC and recovery aliases so requests with different
            // labels cannot power-reset a switch during reconciliation or rollback.
            let mut scopes = request_switch_scopes(node)
                .map_err(|error| tonic::Status::invalid_argument(error.message))?;

            let prepared = self
                .build_ephemeral_switch(node, request_domain)
                .await
                .map_err(|error| tonic::Status::failed_precondition(error.message))?;

            // Keep request aliases when physical discovery has no NVUE client.
            if let Some(client) = prepared.switch().nvue_client() {
                scopes
                    .extend(switch_scopes_for_mutation(client, &node.rack_id, &node.node_id).await);
            }

            Ok::<_, tonic::Status>(scopes)
        }))
        .await;

        let mut scopes = Vec::new();

        for result in results {
            scopes.extend(result?);
        }

        Ok(scopes)
    }

    /// Synchronously inspect the fabric and return the observed configuration
    /// (topology and NMX Controller static config) read from enabled primary.
    ///
    /// Per-switch inspection errors are returned in each switch status. A
    /// response fails only when no switch can be inspected or a single
    /// authoritative NMX Controller source cannot be identified. This RPC does
    /// not change switch configuration.
    pub(crate) async fn handle_get_scale_up_fabric_status(
        &self,
        req: tonic::Request<rm::GetScaleUpFabricStatusRequest>,
    ) -> std::result::Result<tonic::Response<rm::GetScaleUpFabricStatusResponse>, tonic::Status>
    {
        let r = req.into_inner();
        let nodes: Vec<rm::NodeInfo> = r.nodes.map(|ns| ns.nodes).unwrap_or_default();

        if nodes.is_empty() {
            return Ok(tonic::Response::new(
                Self::get_scale_up_fabric_status_failure(
                    "nodes is required and must contain at least one switch",
                    None,
                ),
            ));
        }

        // Primary comes from observed switch state, so callers need no primary hint.
        let status = self
            .read_scale_up_fabric_status(&nodes, r.domain.as_deref(), &[])
            .await;

        let status = match status {
            Ok(status) => status,
            Err((message, partial_status)) => {
                return Ok(tonic::Response::new(
                    Self::get_scale_up_fabric_status_failure(&message, Some(partial_status)),
                ));
            }
        };

        if status
            .switches
            .iter()
            .all(|switch| !switch.error_message.is_empty())
        {
            return Ok(tonic::Response::new(
                Self::get_scale_up_fabric_status_failure(
                    "failed to inspect any requested switch",
                    Some(status),
                ),
            ));
        }

        Ok(tonic::Response::new(rm::GetScaleUpFabricStatusResponse {
            status: rm::ReturnCode::Success.into(),
            fabric_status: Some(status),
            error_message: String::new(),
        }))
    }

    /// Reports whether a switch's scale-up fabric cluster state is enabled.
    ///
    /// NVUE exposes both `enabled` and `start` for an active cluster.
    async fn cluster_state_is_enabled(sw: &dyn SwitchScaleUpManagement) -> RmsResult<bool> {
        let nvue = sw.nvue_client().ok_or_else(|| {
            RmsError::failed_precondition(format!(
                "NVUE client is unavailable for switch '{}'",
                sw.id()
            ))
        })?;

        let cluster = nvue.get_cluster(NVUE_DEFAULT_TIMEOUT).await?;

        Ok(cluster.state.as_deref().is_some_and(|state| {
            state == "start" || ClusterState::try_from(state) == Ok(ClusterState::Enabled)
        }))
    }

    /// Reports whether NMX Controller already holds all desired configuration.
    ///
    /// An unreadable config is treated as non-matching so reconciliation can
    /// recover it through the legacy primary configuration path.
    async fn nmx_config_matches(
        client: &mut dyn Nmxc,
        config: &rm_v2::ScaleUpFabricConfig,
        gateway_id: &str,
    ) -> bool {
        let config_file_names = config
            .extra_static_configs
            .iter()
            .map(|entry| entry.config_file_name.as_str())
            .collect::<Vec<_>>();

        let Ok((topology_type, extra_static_configs)) =
            read_nmx_fabric_config(client, &config_file_names, gateway_id).await
        else {
            return false;
        };

        topology_type == config.topology_type
            && config
                .extra_static_configs
                .iter()
                .all(|entry| extra_static_configs.contains(entry))
    }

    /// Reconciles primary NMX Controller state and requested extra static config.
    ///
    /// Shared primary setup owns cluster enablement, external gRPC, topology,
    /// soft-reset recovery, and extra keys on one NMX-C client. Matching static
    /// config remains unchanged, but runtime convergence is always verified
    /// before the reconciliation job can complete. If RMS reconciles an
    /// `fm_config` value that was not confirmed already configured, NMX
    /// Controller is restarted before convergence is verified. A configured
    /// controller that has discovered fewer than `expected_switch_trays` trays
    /// is restarted once (see `ensure_switch_trays_discovered`), unless
    /// `cancellation` is already set.
    async fn reconcile_scale_up_fabric_primary(
        &self,
        primary: &rm::NodeInfo,
        config: &rm_v2::ScaleUpFabricConfig,
        request_domain: Option<&str>,
        retry_unavailable_hello: bool,
        expected_switch_trays: usize,
        cancellation: &CancellationToken,
    ) -> std::result::Result<(), String> {
        let ephemeral = self
            .build_ephemeral_switch(primary, request_domain)
            .await
            .map_err(|error| error.message)?;

        let switch_target = ephemeral.target_ip.to_string();

        let connection = self.connect_nmx_controller(
            &switch_target,
            &ephemeral.tls_server_name,
            request_domain,
            retry_unavailable_hello,
        );

        self.reconcile_scale_up_fabric_primary_with_switch(
            &primary.node_id,
            &ephemeral,
            config,
            request_domain,
            connection,
        )
        .await?;

        // Shared ownership lets the restart outlive this worker (see below).
        let EphemeralSwitch {
            switch,
            tls_server_name,
            ..
        } = ephemeral;
        let switch: Arc<dyn SwitchScaleUpManagement> = Arc::from(switch);

        let nvue = switch.nvue_client().cloned().ok_or_else(|| {
            format!(
                "NVUE client is unavailable for switch '{}'",
                primary.node_id
            )
        })?;

        let switch_target = switch_target.as_str();
        let tls_server_name = tls_server_name.as_str();

        ensure_switch_trays_discovered(
            &primary.node_id,
            expected_switch_trays,
            NMX_CONTROLLER_CONFIGURED_TIMEOUT,
            NMX_CONTROLLER_CONFIGURED_POLL_DELAY,
            cancellation,
            move || async move {
                // A restart drops existing connections, so each read reconnects.
                match self
                    .connect_nmx_controller(switch_target, tls_server_name, request_domain, false)
                    .await
                {
                    Ok(mut client) => {
                        discovered_switch_tray_count(client.as_mut(), &self.nmx_gateway_id).await
                    }
                    Err(error) => {
                        tracing::warn!(
                            node = %primary.node_id,
                            error = %error,
                            "failed to connect to nmx-controller for switch discovery"
                        );

                        None
                    }
                }
            },
            || {
                let switch = Arc::clone(&switch);
                let nvue = Arc::clone(&nvue);
                let node_id = primary.node_id.clone();

                run_detached(async move {
                    restart_nmx_controller_restoring_start(
                        &node_id,
                        NMX_CONTROLLER_RESTART_SETTLE_TIMEOUT,
                        NMX_CONTROLLER_CONFIGURED_POLL_DELAY,
                        || async {
                            switch
                                .restart_cluster_app(NMX_CONTROLLER_APP_NAME)
                                .await
                                .map_err(|error| error.message)
                        },
                        || async {
                            nvue.get_cluster_app(NMX_CONTROLLER_APP_NAME, NVUE_DEFAULT_TIMEOUT)
                                .await
                                .map(|app| app.is_stopped())
                                .map_err(|error| error.to_string())
                        },
                        || async {
                            switch
                                .start_cluster_app(NMX_CONTROLLER_APP_NAME)
                                .await
                                .map_err(|error| error.message)
                        },
                    )
                    .await
                })
            },
            // The plain poll: this recovery restarts the controller once, so the
            // convergence wait must not soft reset it again.
            || async {
                wait_for_nmx_controller_configured_with_timing(
                    nvue.as_ref(),
                    &primary.node_id,
                    NMX_CONTROLLER_CONFIGURED_TIMEOUT,
                    NMX_CONTROLLER_CONFIGURED_POLL_DELAY,
                )
                .await
                .map_err(|failure| {
                    format!(
                        "nmx-controller did not converge after the switch discovery restart: {}",
                        failure.message
                    )
                })
            },
        )
        .await
    }

    /// Reconciles a prepared switch, allowing tests to control connection failures.
    /// The connection future stays unpolled until manager security is enforced.
    async fn reconcile_scale_up_fabric_primary_with_switch(
        &self,
        node_id: &str,
        ephemeral: &EphemeralSwitch,
        config: &rm_v2::ScaleUpFabricConfig,
        request_domain: Option<&str>,
        connection: impl Future<Output = std::result::Result<Box<dyn Nmxc>, NmxControllerConnectError>>,
    ) -> std::result::Result<(), String> {
        let nvue = ephemeral
            .switch
            .nvue_client()
            .ok_or_else(|| format!("NVUE client is unavailable for switch '{}'", node_id))?;

        let primary_enabled = Self::cluster_state_is_enabled(ephemeral.switch.as_ref())
            .await
            .unwrap_or(false);

        // An enabled primary can still have its external-client port closed, so
        // do not wait for that port here. The configure path below opens it
        // before its own readiness wait.
        if self.switch_tls_roots.insecure_switch && primary_enabled {
            // No job token is threaded down to here, and the restore's report
            // is discarded either way, so the unset runs to completion.
            disable_insecure_nmx_controller_mtls(
                ephemeral.switch.as_ref(),
                &CancellationToken::new(),
            )
            .await
            .map_err(|error| format!("failed to disable NMX-C mTLS: {}", error.message))?;
        }

        if primary_enabled {
            let connection = connection.await;

            if let Err(error @ NmxControllerConnectError::HelloVersionMismatch(_)) = &connection {
                return Err(error.to_string());
            }

            if let Ok(mut client) = connection
                && Self::nmx_config_matches(client.as_mut(), config, &self.nmx_gateway_id).await
            {
                tracing::info!(
                    node = node_id,
                    "NVLink fabric already matches requested state"
                );

                return wait_for_nmx_controller_configured(
                    ephemeral.switch.as_ref(),
                    nvue.as_ref(),
                    node_id,
                )
                .await;
            }
        }

        let response = self
            .configure_scale_up_fabric_manager_on_switch(
                node_id,
                ephemeral,
                &config.topology_type,
                &config.extra_static_configs,
                request_domain,
            )
            .await;

        if response.status != rm::ReturnCode::Success as i32 {
            return Err(format!(
                "failed to configure primary switch '{}': {}",
                node_id, response.message
            ));
        }

        wait_for_nmx_controller_configured(ephemeral.switch.as_ref(), nvue.as_ref(), node_id).await
    }

    /// Reads switch state concurrently, then reads config from enabled primary.
    ///
    /// Exactly one enabled switch is required before NMX Controller config can
    /// be reported; zero enabled switches return empty configuration and multiple
    /// enabled switches are reported as drift. Failures retain completed switch
    /// reads in a partial status.
    async fn read_scale_up_fabric_status(
        &self,
        nodes: &[rm::NodeInfo],
        request_domain: Option<&str>,
        extra_config_files: &[&str],
    ) -> std::result::Result<rm::ScaleUpFabricStatus, (String, rm::ScaleUpFabricStatus)> {
        // Read all switches concurrently to keep this synchronous RPC fast.
        let reads = join_all(
            nodes
                .iter()
                .map(|node| self.read_switch(node, request_domain)),
        )
        .await;

        let (switches, connections): (Vec<_>, Vec<_>) = reads.into_iter().unzip();

        let partial_status = || rm::ScaleUpFabricStatus {
            switches: switches.clone(),
            ..Default::default()
        };

        // One enabled switch is the authoritative NMX Controller source. Multiple enabled
        // switches are drift and cannot be represented as one observed primary.
        let observed_idx = observed_primary_index(switches.iter())
            .map_err(|message| (message, partial_status()))?;

        // Read topology and static config from observed primary (empty when none enabled).
        let primary_connection =
            observed_idx.and_then(|idx| connections.get(idx).cloned().flatten());

        let (topology_type, extra_static_configs) =
            if let Some((switch_target, tls_server_name)) = primary_connection {
                let mut client = self
                    .connect_nmx_controller(&switch_target, &tls_server_name, request_domain, false)
                    .await
                    .map_err(|error| (error.to_string(), partial_status()))?;

                read_nmx_fabric_config(client.as_mut(), extra_config_files, &self.nmx_gateway_id)
                    .await
                    .map_err(|message| (message, partial_status()))?
            } else {
                (String::new(), Vec::new())
            };

        Ok(rm::ScaleUpFabricStatus {
            topology_type,
            extra_static_configs,
            switches,
        })
    }

    /// Reads one switch's observed fabric state and fabric manager app status.
    ///
    /// Cluster-state and app-status queries run concurrently. Inspection errors
    /// remain in `error_message` so other requested switches can still be read.
    /// The target address and TLS name allow the selected primary to be contacted
    /// for its NMX Controller configuration.
    async fn read_switch(
        &self,
        node: &rm::NodeInfo,
        request_domain: Option<&str>,
    ) -> (rm::ScaleUpFabricSwitchStatus, Option<(String, String)>) {
        let mut entry = rm::ScaleUpFabricSwitchStatus {
            node_id: node.node_id.clone(),
            enabled: false,
            fabric_manager_status: String::new(),
            error_message: String::new(),
        };

        let EphemeralSwitch {
            switch: sw,
            target_ip,
            tls_server_name,
        } = match self.build_ephemeral_switch(node, request_domain).await {
            Ok(ephemeral) => ephemeral,
            Err(e) => {
                entry.error_message = e.message;
                return (entry, None);
            }
        };

        let connection = Some((target_ip.to_string(), tls_server_name));

        // Query cluster state and fabric manager app status concurrently.
        let (enabled_result, apps_result) =
            tokio::join!(Self::cluster_state_is_enabled(sw.as_ref()), async {
                let nvue = sw.nvue_client().ok_or_else(|| {
                    RmsError::failed_precondition(format!(
                        "NVUE client is unavailable for switch '{}'",
                        sw.id()
                    ))
                })?;

                nvue.get_cluster_app(NMX_CONTROLLER_APP_NAME, NVUE_DEFAULT_TIMEOUT)
                    .await
                    .map_err(RmsError::from)
            },);

        match enabled_result {
            Ok(enabled) => entry.enabled = enabled,
            Err(error) => {
                entry.error_message = error.message;
                return (entry, connection);
            }
        }

        // Best-effort raw fabric manager app status reported by the switch.
        match apps_result {
            Ok(apps) => {
                if let Some(app_status) = apps.status {
                    entry.fabric_manager_status = app_status.to_string();
                }
            }
            Err(error) => {
                tracing::debug!(
                    node = %entry.node_id,
                    error = %error.message,
                    "nmx-controller status read failed"
                );
            }
        }

        (entry, connection)
    }
}

#[cfg(test)]
mod reconciliation_tests;

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::libnmxc::managed_config::StaticConfigEntry;

    use nvue_client::{
        ClientConfig as NvueClientConfig, ClientCredentials as NvueClientCredentials,
        ClientEndpoint as NvueClientEndpoint, SharedClient as SharedNvueClient,
    };
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use std::sync::Mutex;

    use serde_json::Value;

    use super::super::{
        NmxHelloVersionMismatch, NmxSetStaticConfigResult, hello_nmx_controller,
        set_nmx_static_config,
    };
    use super::*;
    use crate::domain::node::Node;
    use crate::libnmxc::{NmxcError, nmxc_model, test_support::FakeNmxc};

    /// Minimal `SwitchScaleUpManagement` fake for the external-client gRPC
    /// snapshot/rollback helpers.
    ///
    /// `check_grpc_status` returns the configured value, or an error when it is
    /// `None`, and every `enable_grpc_for_external_clients` call is recorded so
    /// the rollback's disable/re-enable decision can be asserted. All other
    /// methods are unexpected: these helpers must touch only external gRPC.
    struct FakeExternalGrpcSwitch {
        grpc_status: Option<Value>,
        fail_enable: bool,
        enable_calls: Mutex<Vec<(String, bool)>>,
    }

    impl FakeExternalGrpcSwitch {
        fn with_status(grpc_status: Option<Value>) -> Self {
            Self {
                grpc_status,
                fail_enable: false,
                enable_calls: Mutex::new(Vec::new()),
            }
        }

        fn recording(fail_enable: bool) -> Self {
            Self {
                grpc_status: None,
                fail_enable,
                enable_calls: Mutex::new(Vec::new()),
            }
        }
    }

    impl Node for FakeExternalGrpcSwitch {
        fn id(&self) -> &str {
            "sw-01"
        }

        fn rack_id(&self) -> &str {
            "rack-01"
        }

        fn node_type(&self) -> NodeType {
            NodeType::SwitchGb200Nvidia
        }

        fn get_info(&self) -> HashMap<String, String> {
            HashMap::new()
        }
    }

    #[async_trait::async_trait]
    impl SwitchScaleUpManagement for FakeExternalGrpcSwitch {
        fn nvue_client(&self) -> Option<&nvue_client::SharedClient> {
            None
        }

        async fn set_cluster_state(&self, _enabled: bool) -> crate::utilities::error::Result<()> {
            Err(RmsError::internal("unexpected set_cluster_state call"))
        }

        async fn get_cluster_state(&self) -> crate::utilities::error::Result<Value> {
            Err(RmsError::internal("unexpected get_cluster_state call"))
        }

        async fn nvue_hello(&self) -> crate::utilities::error::Result<()> {
            Err(RmsError::internal("unexpected nvue_hello call"))
        }

        async fn get_cluster_apps_status(
            &self,
            _app_name: &str,
        ) -> crate::utilities::error::Result<Value> {
            Err(RmsError::internal(
                "unexpected get_cluster_apps_status call",
            ))
        }

        async fn enable_grpc_for_external_clients(
            &self,
            app_name: &str,
            enabled: bool,
        ) -> crate::utilities::error::Result<Value> {
            self.enable_calls
                .lock()
                .unwrap()
                .push((app_name.to_owned(), enabled));

            if self.fail_enable {
                Err(RmsError::internal("switch unreachable"))
            } else {
                Ok(serde_json::json!({}))
            }
        }

        async fn gnmi_service(&self, _enabled: bool) -> crate::utilities::error::Result<Value> {
            Err(RmsError::internal("unexpected gnmi_service call"))
        }

        async fn check_grpc_status(
            &self,
            _app_name: &str,
            _target_switch: &str,
        ) -> crate::utilities::error::Result<Value> {
            match &self.grpc_status {
                Some(status) => Ok(status.clone()),
                None => Err(RmsError::internal("switch unreachable")),
            }
        }

        async fn restart_cluster_app(
            &self,
            _app_name: &str,
        ) -> crate::utilities::error::Result<()> {
            Err(RmsError::internal("unexpected restart_cluster_app call"))
        }

        async fn start_cluster_app(&self, _app_name: &str) -> crate::utilities::error::Result<()> {
            Err(RmsError::internal("unexpected start_cluster_app call"))
        }

        async fn reset_sdn_factory_default(&self) -> crate::utilities::error::Result<String> {
            Err(RmsError::internal(
                "unexpected reset_sdn_factory_default call",
            ))
        }
    }

    #[tokio::test]
    async fn read_external_grpc_enabled_reports_admin_state() {
        let enabled = FakeExternalGrpcSwitch::with_status(Some(serde_json::json!({
            "summary": { "grpc_enabled": true },
        })));

        assert!(read_external_grpc_enabled(&enabled, "192.0.2.10").await);

        let disabled = FakeExternalGrpcSwitch::with_status(Some(serde_json::json!({
            "summary": { "grpc_enabled": false },
        })));

        assert!(!read_external_grpc_enabled(&disabled, "192.0.2.10").await);
    }

    #[tokio::test]
    async fn read_external_grpc_enabled_selects_disabled_on_missing_or_unreadable_state() {
        // A missing field selects disabled as the rollback target.
        let missing = FakeExternalGrpcSwitch::with_status(Some(serde_json::json!({
            "summary": {},
        })));

        assert!(!read_external_grpc_enabled(&missing, "192.0.2.10").await);

        // An unreachable switch selects a best-effort disable during rollback.
        let unreadable = FakeExternalGrpcSwitch::with_status(None);

        assert!(!read_external_grpc_enabled(&unreadable, "192.0.2.10").await);
    }

    #[tokio::test]
    async fn restore_primary_external_grpc_tears_down_port_opened_from_disabled() {
        let switch = FakeExternalGrpcSwitch::recording(false);
        let mut errors = Vec::new();

        // Pre-request state was disabled, so rollback must close the port V2 opened.
        restore_primary_external_grpc(&switch, "sw-01", false, &mut errors).await;

        assert!(errors.is_empty());
        assert_eq!(
            *switch.enable_calls.lock().unwrap(),
            vec![("nmx-controller".to_owned(), false)],
            "rollback must disable external-client gRPC when it was disabled before the request"
        );
    }

    #[tokio::test]
    async fn restore_primary_external_grpc_preserves_previously_open_port() {
        let switch = FakeExternalGrpcSwitch::recording(false);
        let mut errors = Vec::new();

        // Pre-request state was already exposed; rollback must not close it.
        restore_primary_external_grpc(&switch, "sw-01", true, &mut errors).await;

        assert!(errors.is_empty());
        assert_eq!(
            *switch.enable_calls.lock().unwrap(),
            vec![("nmx-controller".to_owned(), true)],
            "rollback must re-enable external-client gRPC when it was open before the request"
        );
    }

    #[tokio::test]
    async fn restore_primary_external_grpc_records_error_without_panicking() {
        let switch = FakeExternalGrpcSwitch::recording(true);
        let mut errors = Vec::new();

        // Best-effort: an unreachable switch (the common rollback trigger) must
        // surface a recorded error instead of propagating or panicking.
        restore_primary_external_grpc(&switch, "sw-01", false, &mut errors).await;

        assert_eq!(switch.enable_calls.lock().unwrap().len(), 1);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].contains("sw-01"));
        assert!(errors[0].contains("external gRPC state"));
    }

    #[tokio::test]
    async fn hello_retries_transient_controller_startup_failure() {
        let mut client = FakeNmxc {
            hello_results: VecDeque::from([
                Err(NmxcError::Status(tonic::Status::unavailable(
                    "REST server is not initialized",
                ))),
                Ok(FakeNmxc::hello_response()),
            ]),
            ..FakeNmxc::default()
        };

        hello_nmx_controller(&mut client, "switch-01", "test-gateway", true)
            .await
            .expect("transient Hello failure should be retried");

        assert_eq!(client.hello_calls.len(), 2);
    }

    #[tokio::test]
    async fn hello_does_not_retry_permanent_failure() {
        let mut client = FakeNmxc {
            hello_results: VecDeque::from([
                Err(NmxcError::Status(tonic::Status::unauthenticated(
                    "invalid credentials",
                ))),
                Ok(FakeNmxc::hello_response()),
            ]),
            ..FakeNmxc::default()
        };

        let error = hello_nmx_controller(&mut client, "switch-01", "test-gateway", true)
            .await
            .expect_err("permanent Hello failure should not be retried");

        assert!(error.to_string().contains("invalid credentials"));
        assert_eq!(client.hello_calls.len(), 1);
    }

    #[tokio::test]
    async fn hello_does_not_retry_or_expose_controller_error_when_retry_is_disabled() {
        let mut client = FakeNmxc {
            hello_results: VecDeque::from([
                Err(NmxcError::Status(tonic::Status::unavailable(
                    "REST server is not initialized",
                ))),
                Ok(FakeNmxc::hello_response()),
            ]),
            ..FakeNmxc::default()
        };

        let error = hello_nmx_controller(&mut client, "switch-01", "test-gateway", false)
            .await
            .expect_err("Hello should not retry when retry is disabled");

        assert_eq!(error.to_string(), "NMX Controller Hello failed");
        assert_eq!(client.hello_calls.len(), 1);
    }

    #[tokio::test]
    async fn hello_logs_and_reports_version_mismatch_without_retrying() {
        let log = tempfile::NamedTempFile::new().unwrap();

        let subscriber = tracing_subscriber::fmt()
            .with_writer(log.reopen().unwrap())
            .with_ansi(false)
            .without_time()
            .with_target(false)
            .finish();

        let _subscriber = tracing::subscriber::set_default(subscriber);

        for retry_unavailable in [false, true] {
            let mut client = FakeNmxc {
                hello_results: VecDeque::from([
                    Err(NmxcError::HelloVersionMismatch {
                        major_version: 2,
                        minor_version: 60,
                    }),
                    Ok(FakeNmxc::hello_response()),
                ]),
                ..FakeNmxc::default()
            };

            let error =
                hello_nmx_controller(&mut client, "switch-01", "test-gateway", retry_unavailable)
                    .await
                    .expect_err("version mismatch should fail immediately");

            assert!(matches!(
                &error,
                NmxControllerConnectError::HelloVersionMismatch(NmxHelloVersionMismatch {
                    major_version: 2,
                    minor_version: 60,
                })
            ));

            assert_eq!(
                error.to_string(),
                "NMX Controller Hello failed: NMX-C Hello version mismatch (sent 2.60)"
            );

            assert_eq!(client.hello_calls, ["test-gateway"]);
        }

        let warnings = std::fs::read_to_string(log.path()).unwrap();

        assert_eq!(warnings.lines().count(), 2);

        for warning in warnings.lines() {
            assert!(warning.contains("WARN NMX-C Hello version mismatch"));
            assert!(warning.contains("switch_target=switch-01"));
            assert!(warning.contains("sent_major_version=2"));
            assert!(warning.contains("sent_minor_version=60"));
        }
    }

    fn node_with_ip(node_id: &str, address: &str, descriptor_only: bool) -> rm::NodeInfo {
        rm::NodeInfo {
            node_id: node_id.to_owned(),
            rack_id: "rack-01".to_owned(),
            r#type: (!descriptor_only).then_some(rm::NodeType::SwitchVrnvl72Nvidia as i32),
            node_descriptor: descriptor_only.then(|| rm::NodeDescriptor {
                attributes: HashMap::from([
                    ("role".to_owned(), "switch".to_owned()),
                    ("vendor".to_owned(), "nvidia".to_owned()),
                    ("product_family".to_owned(), "vrnvl72".to_owned()),
                ]),
            }),
            host_endpoint: Some(rm::Endpoint {
                interface: Some(rm::NetworkInterface {
                    ip_address: address.to_owned(),
                    mac_address: String::new(),
                    host_name: None,
                }),
                port: 443,
                credentials: Some(rm::Credentials {
                    auth: Some(rm::credentials::Auth::UserPass(rm::UsernamePassword {
                        username: "admin".to_owned(),
                        password: "password".to_owned(),
                    })),
                }),
            }),
            ..Default::default()
        }
    }

    fn secondary_management_endpoint(address: &str) -> rm::Endpoint {
        rm::Endpoint {
            interface: Some(rm::NetworkInterface {
                ip_address: address.to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn with_secondary_management_endpoint(mut node: rm::NodeInfo, address: &str) -> rm::NodeInfo {
        node.additional_host_endpoints
            .push(secondary_management_endpoint(address));

        node
    }

    fn test_nvue_client(server: &MockServer) -> SharedNvueClient {
        NvueClient::new(NvueClientConfig {
            endpoint: NvueClientEndpoint::http(
                server.address().ip().to_string(),
                server.address().port(),
            ),
            credentials: NvueClientCredentials::new("admin", "password"),
            dangerously_accept_invalid_certs: false,
        })
        .expect("test NVUE client should be valid")
    }

    #[test]
    fn configured_wait_production_timeout_is_three_minutes() {
        assert_eq!(
            NMX_CONTROLLER_CONFIGURED_TIMEOUT,
            Duration::from_secs(3 * 60)
        );
    }

    #[test]
    fn get_node_ips_uses_legacy_and_descriptor_host_endpoints()
    -> Result<(), Box<dyn std::error::Error>> {
        let first = node_with_ip("sw-01", "10.1.2.101", false);
        let second = node_with_ip("sw-02", "10.1.2.102", true);

        let node_ips = get_node_ips(&[first, second], true).map_err(std::io::Error::other)?;

        assert_eq!(node_ips.primary.len(), 2);
        assert!(node_ips.primary.contains(&"10.1.2.101".parse()?));
        assert!(node_ips.primary.contains(&"10.1.2.102".parse()?));
        assert_eq!(node_ips.secondary, None);

        Ok(())
    }

    #[test]
    fn get_node_ips_includes_secondary_addresses() -> Result<(), Box<dyn std::error::Error>> {
        let first = with_secondary_management_endpoint(
            node_with_ip("sw-01", "10.1.2.101", false),
            "10.1.3.101",
        );

        let second = with_secondary_management_endpoint(
            node_with_ip("sw-02", "10.1.2.102", true),
            "10.1.3.102",
        );

        let desired =
            get_node_ips_for_request(NodeType::SwitchVrnvl72Nvidia, &[first, second], true)
                .map_err(std::io::Error::other)?
                .ok_or_else(|| std::io::Error::other("node IP configuration should be required"))?;

        assert_eq!(desired.primary.len(), 2);
        assert!(desired.primary.contains(&"10.1.2.101".parse()?));
        assert!(desired.primary.contains(&"10.1.2.102".parse()?));

        let secondary = desired.secondary.ok_or("secondary addresses are missing")?;

        assert_eq!(secondary.len(), 2);
        assert!(secondary.contains(&"10.1.3.101".parse()?));
        assert!(secondary.contains(&"10.1.3.102".parse()?));

        Ok(())
    }

    #[test]
    fn other_dispatch_paths_ignore_additional_host_endpoints()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut node = node_with_ip("sw-01", "10.1.2.101", false);
        node.r#type = Some(rm::NodeType::SwitchGb200Nvidia as i32);
        node.additional_host_endpoints = vec![rm::Endpoint::default(), rm::Endpoint::default()];

        assert_eq!(
            get_node_ips_for_request(NodeType::SwitchGb200Nvidia, &[node], true)?,
            None
        );

        Ok(())
    }

    #[test]
    fn secondary_management_endpoint_requires_ip_interface() {
        let cases = [
            (
                vec![rm::Endpoint::default()],
                "must contain a network interface",
            ),
            (
                vec![secondary_management_endpoint("not-an-ip")],
                "has invalid IP address",
            ),
        ];

        for (additional_host_endpoints, expected_message) in cases {
            let mut node = node_with_ip("sw-01", "10.1.2.101", false);
            node.additional_host_endpoints = additional_host_endpoints;

            let error = get_node_ips(&[node], true).unwrap_err();
            assert!(error.contains(expected_message), "{error}");
        }
    }

    #[test]
    fn secondary_management_address_uses_first_additional_endpoint()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut node = node_with_ip("sw-01", "10.1.2.101", false);

        node.additional_host_endpoints = vec![
            secondary_management_endpoint("10.1.3.101"),
            secondary_management_endpoint("10.1.3.102"),
        ];

        let desired = get_node_ips(&[node], true).map_err(std::io::Error::other)?;

        assert_eq!(
            desired.secondary,
            Some(ClusterNodeServerAddresses::from(["10.1.3.101".parse()?]))
        );

        Ok(())
    }

    #[test]
    fn secondary_management_addresses_reject_duplicates_and_primary_overlaps() {
        let cases = [
            (
                vec![
                    with_secondary_management_endpoint(
                        node_with_ip("sw-01", "10.1.2.101", false),
                        "10.1.3.101",
                    ),
                    with_secondary_management_endpoint(
                        node_with_ip("sw-02", "10.1.2.102", false),
                        "10.1.3.101",
                    ),
                ],
                "duplicate secondary management IP address",
            ),
            (
                vec![
                    with_secondary_management_endpoint(
                        node_with_ip("sw-01", "10.1.2.101", false),
                        "10.1.2.102",
                    ),
                    node_with_ip("sw-02", "10.1.2.102", false),
                ],
                "primary and secondary management IP addresses overlap",
            ),
        ];

        for (nodes, expected_message) in cases {
            let error = get_node_ips(&nodes, true).unwrap_err();

            assert!(error.contains(expected_message), "{error}");
        }
    }

    #[test]
    fn mixed_node_types_are_rejected_regardless_of_selected_type() {
        let mut incompatible = node_with_ip("sw-01", "10.1.2.101", false);
        incompatible.r#type = Some(rm::NodeType::SwitchGb200Nvidia as i32);
        let supported = node_with_ip("sw-02", "10.1.2.102", false);

        let error = get_node_ips_for_request(
            NodeType::SwitchGb200Nvidia,
            &[incompatible, supported],
            true,
        )
        .unwrap_err();

        assert_eq!(error, "node IP configuration does not support node 'sw-01'");
    }

    #[tokio::test]
    async fn configured_wait_follows_transitional_control_plane_states() {
        let server = MockServer::start().await;
        let app_path = "/nvue_v1/cluster/apps/nmx-controller";

        for state in [
            "CONTROL_PLANE_STATE_UNCONFIGURED",
            "CONTROL_PLANE_STATE_OFFLINE",
            "CONTROL_PLANE_STATE_STANDBY",
        ] {
            Mock::given(method("GET"))
                .and(path(app_path))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "status": "not ok",
                    "addition-info": state,
                })))
                .up_to_n_times(1)
                .expect(1)
                .mount(&server)
                .await;
        }

        Mock::given(method("GET"))
            .and(path(app_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "additional-info": "CONTROL_PLANE_STATE_CONFIGURED",
            })))
            .expect(1)
            .mount(&server)
            .await;

        let nvue = test_nvue_client(&server);

        wait_for_nmx_controller_configured_with_timing(
            &nvue,
            "sw-01",
            Duration::from_secs(1),
            Duration::ZERO,
        )
        .await
        .expect("configured state should complete the convergence wait");
    }

    #[tokio::test]
    async fn configured_wait_retries_transient_nvue_read_failure() {
        let server = MockServer::start().await;
        let app_path = "/nvue_v1/cluster/apps/nmx-controller";

        Mock::given(method("GET"))
            .and(path(app_path))
            .respond_with(ResponseTemplate::new(503).set_body_string("temporary NVUE failure"))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path(app_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "addition-info": "CONTROL_PLANE_STATE_CONFIGURED",
            })))
            .expect(1)
            .mount(&server)
            .await;

        let nvue = test_nvue_client(&server);

        wait_for_nmx_controller_configured_with_timing(
            &nvue,
            "sw-01",
            Duration::from_secs(1),
            Duration::ZERO,
        )
        .await
        .expect("transient NVUE failure should remain retryable");
    }

    #[tokio::test]
    async fn configured_wait_soft_resets_once_after_unhealthy_timeout() {
        let server = MockServer::start().await;
        let app_path = "/nvue_v1/cluster/apps/nmx-controller";

        Mock::given(method("GET"))
            .and(path(app_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "not ok",
                "reason": "NMXC: ERROR",
                "addition-info": "CONTROL_PLANE_STATE_STANDBY",
            })))
            .up_to_n_times(1)
            .expect(1)
            .mount(&server)
            .await;

        Mock::given(method("GET"))
            .and(path(app_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "addition-info": "CONTROL_PLANE_STATE_CONFIGURED",
            })))
            .expect(1)
            .mount(&server)
            .await;

        let nvue = test_nvue_client(&server);
        let restart_calls = AtomicUsize::new(0);

        wait_for_nmx_controller_configured_with_recovery(
            &nvue,
            "sw-01",
            Duration::ZERO,
            Duration::ZERO,
            || async {
                restart_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .expect("configured state after soft reset should complete convergence");

        assert_eq!(restart_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn configured_wait_does_not_soft_reset_after_nvue_only_timeout() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster/apps/nmx-controller"))
            .respond_with(ResponseTemplate::new(503).set_body_string("NVUE unavailable"))
            .expect(1)
            .mount(&server)
            .await;

        let nvue = test_nvue_client(&server);
        let restart_calls = AtomicUsize::new(0);

        let error = wait_for_nmx_controller_configured_with_recovery(
            &nvue,
            "sw-01",
            Duration::ZERO,
            Duration::ZERO,
            || async {
                restart_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .expect_err("NVUE-only timeout must fail without soft reset");

        assert!(error.contains("HTTP GET /nvue_v1/cluster/apps/nmx-controller returned 503"));
        assert_eq!(restart_calls.load(Ordering::SeqCst), 0);
    }

    /// Builds a topology with one switch ASIC per `(chassis, tray)` entry.
    fn switch_topology(switches: &[(&str, u64)]) -> nmxc_model::FmTopologyInfo {
        nmxc_model::FmTopologyInfo {
            device_topo_info: switches
                .iter()
                .map(|(chassis, tray)| nmxc_model::DeviceTopoInfo {
                    device: Some(nmxc_model::device_topo_info::Device::SwitchTopoInfo(
                        nmxc_model::SwitchTopoInfo {
                            loc: Some(nmxc_model::LocationInfo {
                                chassis_serial_number: (*chassis).to_owned(),
                                tray_index: *tray,
                                location: None,
                            }),
                            ..Default::default()
                        },
                    )),
                })
                .collect(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn discovered_switch_tray_count_groups_asics_by_tray() {
        let mut client = FakeNmxc {
            topology_results: VecDeque::from([Ok(switch_topology(&[
                ("rack-A01", 10),
                ("rack-A01", 10),
                ("rack-A01", 11),
                ("rack-A01", 11),
                ("rack-A01", 12),
            ]))]),
            ..Default::default()
        };

        assert_eq!(
            discovered_switch_tray_count(&mut client, "gateway").await,
            Some(3)
        );
        assert_eq!(client.topology_calls, ["gateway"]);
    }

    #[tokio::test]
    async fn discovered_switch_tray_count_is_inconclusive_without_identity_or_topology() {
        let mut missing_identity = FakeNmxc {
            topology_results: VecDeque::from([Ok(switch_topology(&[("rack-A01", 10), ("", 11)]))]),
            ..Default::default()
        };

        assert_eq!(
            discovered_switch_tray_count(&mut missing_identity, "gateway").await,
            None
        );

        // An unscripted read returns an error.
        let mut unreadable = FakeNmxc::default();

        assert_eq!(
            discovered_switch_tray_count(&mut unreadable, "gateway").await,
            None
        );
    }

    /// Runs the discovery check with scripted counts and records each step.
    async fn run_discovery_check(
        expected_trays: usize,
        counts: Vec<Option<usize>>,
        restart_result: std::result::Result<(), String>,
    ) -> (std::result::Result<(), String>, usize, usize, usize) {
        run_discovery_check_for(Duration::ZERO, expected_trays, counts, restart_result).await
    }

    /// Like `run_discovery_check`, polling discovery for `discovery_timeout`.
    /// Reads past the end of `counts` are unreadable.
    async fn run_discovery_check_for(
        discovery_timeout: Duration,
        expected_trays: usize,
        counts: Vec<Option<usize>>,
        restart_result: std::result::Result<(), String>,
    ) -> (std::result::Result<(), String>, usize, usize, usize) {
        let counts = Mutex::new(VecDeque::from(counts));
        let count_calls = AtomicUsize::new(0);
        let restart_calls = AtomicUsize::new(0);
        let wait_calls = AtomicUsize::new(0);

        let (count_calls_ref, restart_calls_ref, wait_calls_ref) =
            (&count_calls, &restart_calls, &wait_calls);

        let result = ensure_switch_trays_discovered(
            "sw-01",
            expected_trays,
            discovery_timeout,
            Duration::from_millis(1),
            &CancellationToken::new(),
            || {
                count_calls_ref.fetch_add(1, Ordering::SeqCst);
                let next = counts.lock().unwrap().pop_front().flatten();
                async move { next }
            },
            move || async move {
                restart_calls_ref.fetch_add(1, Ordering::SeqCst);
                restart_result
            },
            move || async move {
                wait_calls_ref.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;

        (
            result,
            count_calls.load(Ordering::SeqCst),
            restart_calls.load(Ordering::SeqCst),
            wait_calls.load(Ordering::SeqCst),
        )
    }

    #[tokio::test]
    async fn discovery_check_does_not_restart_when_every_tray_is_discovered() {
        let (result, counts, restarts, waits) = run_discovery_check(9, vec![Some(9)], Ok(())).await;

        result.expect("complete discovery should pass");
        assert_eq!((counts, restarts, waits), (1, 0, 0));
    }

    #[tokio::test]
    async fn discovery_check_does_not_restart_when_discovery_is_unreadable() {
        let (result, counts, restarts, waits) = run_discovery_check(9, vec![None], Ok(())).await;

        result.expect("unreadable discovery is inconclusive");
        assert_eq!((counts, restarts, waits), (1, 0, 0));
    }

    #[tokio::test]
    async fn discovery_check_restarts_once_when_configured_without_every_tray() {
        let (result, counts, restarts, waits) =
            run_discovery_check(9, vec![Some(5), Some(9)], Ok(())).await;

        result.expect("restart that discovers every tray should pass");
        assert_eq!((counts, restarts, waits), (2, 1, 1));
    }

    #[tokio::test]
    async fn discovery_check_fails_when_trays_stay_missing_after_restart() {
        let (result, counts, restarts, waits) =
            run_discovery_check(9, vec![Some(5), Some(5)], Ok(())).await;

        let error = result.expect_err("trays missing after restart must fail");

        assert!(
            error.contains("discovered 5 of 9 switch trays after restart"),
            "{error}"
        );
        assert_eq!((counts, restarts, waits), (2, 1, 1));
    }

    #[tokio::test]
    async fn discovery_check_fails_when_the_final_read_fails_after_a_shortage() {
        // After the restart: one read of 5 trays, then only failed reads.
        let (result, counts, restarts, waits) =
            run_discovery_check_for(Duration::from_millis(50), 9, vec![Some(5), Some(5)], Ok(()))
                .await;

        let error = result.expect_err("a failed final read must not hide the shortage");

        assert!(
            error.contains("discovered 5 of 9 switch trays after restart"),
            "{error}"
        );
        assert!(counts >= 3, "expected a failed read after the shortage");
        assert_eq!((restarts, waits), (1, 1));
    }

    #[tokio::test]
    async fn discovery_check_fails_when_discovery_is_unreadable_after_restart() {
        let (result, counts, restarts, waits) =
            run_discovery_check(9, vec![Some(5), None], Ok(())).await;

        let error = result.expect_err("recovery was never observed");

        assert!(
            error.contains("could not read switch discovery after nmx-controller restart"),
            "{error}"
        );
        assert!(error.contains("5 of 9 switch trays"), "{error}");
        assert_eq!((counts, restarts, waits), (2, 1, 1));
    }

    /// Runs the restart with scripted outcomes and counts state reads and starts.
    /// The settle window is zero, so the controller state is read once.
    async fn run_restart_restoring_start(
        restart_result: std::result::Result<(), String>,
        stopped: std::result::Result<bool, String>,
        start_result: std::result::Result<(), String>,
    ) -> (std::result::Result<(), String>, usize, usize) {
        run_restart_restoring_start_with_states(
            Duration::ZERO,
            restart_result,
            vec![stopped],
            start_result,
        )
        .await
    }

    /// Like `run_restart_restoring_start`, reading each scripted state in turn
    /// for `settle_timeout`. Reads past the end repeat the last state.
    async fn run_restart_restoring_start_with_states(
        settle_timeout: Duration,
        restart_result: std::result::Result<(), String>,
        states: Vec<std::result::Result<bool, String>>,
        start_result: std::result::Result<(), String>,
    ) -> (std::result::Result<(), String>, usize, usize) {
        let states = Mutex::new(VecDeque::from(states));
        let state_reads = AtomicUsize::new(0);
        let starts = AtomicUsize::new(0);
        let (states_ref, state_reads_ref, starts_ref) = (&states, &state_reads, &starts);

        let result = restart_nmx_controller_restoring_start(
            "sw-01",
            settle_timeout,
            Duration::from_millis(1),
            move || async move { restart_result },
            move || {
                state_reads_ref.fetch_add(1, Ordering::SeqCst);
                let mut states = states_ref.lock().unwrap();
                let state = if states.len() > 1 {
                    states.pop_front()
                } else {
                    states.front().cloned()
                }
                .expect("at least one scripted state");
                async move { state }
            },
            move || async move {
                starts_ref.fetch_add(1, Ordering::SeqCst);
                start_result
            },
        )
        .await;

        (
            result,
            state_reads.load(Ordering::SeqCst),
            starts.load(Ordering::SeqCst),
        )
    }

    #[tokio::test]
    async fn restart_success_does_not_read_state_or_start() {
        let (result, state_reads, starts) =
            run_restart_restoring_start(Ok(()), Ok(true), Ok(())).await;

        result.expect("restart succeeded");
        assert_eq!((state_reads, starts), (0, 0));
    }

    #[tokio::test]
    async fn failed_restart_starts_a_stopped_controller_once_and_keeps_the_error() {
        let (result, state_reads, starts) =
            run_restart_restoring_start(Err("@start failed".into()), Ok(true), Ok(())).await;

        let error = result.expect_err("the restart error must be preserved");

        assert!(error.contains("@start failed"), "{error}");
        assert!(error.contains("has been started again"), "{error}");
        assert_eq!((state_reads, starts), (1, 1));
    }

    #[tokio::test]
    async fn failed_restart_reports_a_failed_start_attempt() {
        let (result, state_reads, starts) = run_restart_restoring_start(
            Err("@start failed".into()),
            Ok(true),
            Err("still failing".into()),
        )
        .await;

        let error = result.expect_err("restart failed");

        assert!(error.contains("@start failed"), "{error}");
        assert!(
            error.contains("could not be started: still failing"),
            "{error}"
        );
        assert_eq!((state_reads, starts), (1, 1));
    }

    #[tokio::test]
    async fn failed_restart_starts_a_controller_that_stops_after_the_timeout() {
        // The stop wait timed out while the app still ran; the stop then lands.
        let (result, state_reads, starts) = run_restart_restoring_start_with_states(
            Duration::from_secs(5),
            Err("timed out waiting for NVUE action".into()),
            vec![Ok(false), Ok(false), Ok(true)],
            Ok(()),
        )
        .await;

        let error = result.expect_err("the restart error must be preserved");

        assert!(error.contains("timed out waiting"), "{error}");
        assert!(error.contains("has been started again"), "{error}");
        assert_eq!((state_reads, starts), (3, 1));
    }

    #[tokio::test]
    async fn failed_restart_reports_a_controller_still_running_after_the_window() {
        let (result, state_reads, starts) = run_restart_restoring_start_with_states(
            Duration::from_millis(20),
            Err("timed out waiting for NVUE action".into()),
            vec![Ok(false)],
            Ok(()),
        )
        .await;

        let error = result.expect_err("restart failed");

        assert!(error.contains("timed out waiting"), "{error}");
        assert!(error.contains("may still stop it"), "{error}");
        assert!(state_reads >= 2, "expected repeated state reads");
        assert_eq!(starts, 0);
    }

    #[tokio::test]
    async fn failed_restart_does_not_start_a_running_or_unreadable_controller() {
        let (result, state_reads, starts) =
            run_restart_restoring_start(Err("@stop failed".into()), Ok(false), Ok(())).await;

        let error = result.expect_err("restart failed");

        assert!(error.starts_with("@stop failed; "), "{error}");
        assert!(error.contains("still running"), "{error}");
        assert_eq!((state_reads, starts), (1, 0));

        let (result, state_reads, starts) = run_restart_restoring_start(
            Err("@stop failed".into()),
            Err("NVUE unreachable".into()),
            Ok(()),
        )
        .await;

        let error = result.expect_err("restart failed");

        assert!(error.contains("@stop failed"), "{error}");
        assert!(error.contains("NVUE unreachable"), "{error}");
        assert_eq!((state_reads, starts), (1, 0));
    }

    #[tokio::test]
    async fn detached_restart_completes_after_the_worker_is_aborted() {
        let stopped = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let (worker_stopped, worker_started) = (Arc::clone(&stopped), Arc::clone(&started));

        let worker = tokio::spawn(async move {
            run_detached(async move {
                worker_stopped.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(50)).await;
                worker_started.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .await
        });

        // Abort the worker between the stop and the start, as shutdown would.
        while stopped.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        worker.abort();
        assert!(worker.await.unwrap_err().is_cancelled());

        tokio::time::timeout(Duration::from_secs(5), async {
            while started.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the restart must finish after the worker is aborted");
    }

    #[tokio::test]
    async fn detached_restart_returns_the_operation_result() {
        run_detached(async { Ok(()) }).await.expect("success");

        assert_eq!(
            run_detached(async { Err("@start failed".to_owned()) }).await,
            Err("@start failed".to_owned())
        );
    }

    #[tokio::test]
    async fn discovery_check_does_not_restart_a_cancelled_job() {
        let cancellation = CancellationToken::new();
        cancellation.cancel();
        let restarts = AtomicUsize::new(0);
        let restarts_ref = &restarts;

        let result = ensure_switch_trays_discovered(
            "sw-01",
            9,
            Duration::ZERO,
            Duration::ZERO,
            &cancellation,
            || async { Some(5) },
            move || async move {
                restarts_ref.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
            || async { Ok(()) },
        )
        .await;

        let error = result.expect_err("a cancelled job must not restart NMX-C");

        assert!(error.contains("cancelled"), "{error}");
        assert!(error.contains("5 of 9 switch trays"), "{error}");
        assert_eq!(restarts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn discovery_check_ignores_a_read_that_completes_after_the_deadline() {
        let reads = AtomicUsize::new(0);
        let reads_ref = &reads;
        let started = tokio::time::Instant::now();

        let result = ensure_switch_trays_discovered(
            "sw-01",
            9,
            Duration::from_millis(20),
            Duration::from_millis(1),
            &CancellationToken::new(),
            move || async move {
                // The first read finds the shortage; the next is slower than the
                // window and would report every tray.
                if reads_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                    Some(5)
                } else {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    Some(9)
                }
            },
            || async { Ok(()) },
            || async { Ok(()) },
        )
        .await;

        let error = result.expect_err("a count observed after the deadline must not pass");

        assert!(
            error.contains("could not read switch discovery after nmx-controller restart"),
            "{error}"
        );
        assert!(
            started.elapsed() < Duration::from_millis(400),
            "the slow read was not bounded by the deadline"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn discovery_check_reports_restart_failure() {
        let (result, counts, restarts, waits) =
            run_discovery_check(9, vec![Some(5)], Err("NVUE action failed".into())).await;

        let error = result.expect_err("restart failure must fail");

        assert!(error.contains("discovered 5 of 9 switch trays"), "{error}");
        assert!(error.contains("NVUE action failed"), "{error}");
        assert_eq!((counts, restarts, waits), (1, 1, 0));
    }

    #[tokio::test]
    async fn configured_wait_timeout_reports_last_observed_state() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster/apps/nmx-controller"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "status": "ok",
                "reason": "GFM: UNCONFIGURED",
                "addition-info": "CONTROL_PLANE_STATE_UNCONFIGURED",
            })))
            .expect(1)
            .mount(&server)
            .await;

        let nvue = test_nvue_client(&server);

        let error = wait_for_nmx_controller_configured_with_timing(
            &nvue,
            "sw-01",
            Duration::ZERO,
            Duration::ZERO,
        )
        .await
        .expect_err("unconfigured state must not complete the convergence wait");

        assert!(error.message.contains("CONTROL_PLANE_STATE_CONFIGURED"));
        assert!(error.message.contains("CONTROL_PLANE_STATE_UNCONFIGURED"));
        assert!(error.message.contains("GFM: UNCONFIGURED"));
        assert!(error.soft_reset_eligible);
    }

    #[tokio::test]
    async fn configured_wait_timeout_reports_last_nvue_error() {
        let server = MockServer::start().await;

        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster/apps/nmx-controller"))
            .respond_with(ResponseTemplate::new(503).set_body_string("NVUE unavailable"))
            .expect(1)
            .mount(&server)
            .await;

        let nvue = test_nvue_client(&server);

        let error = wait_for_nmx_controller_configured_with_timing(
            &nvue,
            "sw-01",
            Duration::ZERO,
            Duration::ZERO,
        )
        .await
        .expect_err("persistent NVUE failure must fail the convergence wait");

        assert!(
            error
                .message
                .contains("HTTP GET /nvue_v1/cluster/apps/nmx-controller returned 503")
        );

        assert!(!error.soft_reset_eligible);
    }

    #[test]
    fn config_validation_normalizes_requested_keys() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: " topology-a ".into(),
            extra_static_configs: vec![rm::ScaleUpFabricStaticConfig {
                config_file_name: " sm_config.cfg ".into(),
                key: " ROUTING_MODE ".into(),
                value: " value ".into(),
            }],
            ha_config: None,
        };

        let validated =
            validate_scale_up_fabric_config(config).expect("configuration should be valid");

        assert_eq!(validated.topology_type, "topology-a");

        assert_eq!(
            validated.extra_static_configs[0].config_file_name,
            "sm_config.cfg"
        );

        assert_eq!(validated.extra_static_configs[0].key, "ROUTING_MODE");
        assert_eq!(validated.extra_static_configs[0].value, "value");
    }

    #[test]
    fn status_failure_preserves_switch_errors() {
        let status = rm::ScaleUpFabricStatus {
            switches: vec![rm::ScaleUpFabricSwitchStatus {
                node_id: "sw-03".into(),
                error_message: "TLS handshake failed".into(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let response = RackManagerServiceImpl::get_scale_up_fabric_status_failure(
            "failed to inspect any requested switch",
            Some(status),
        );

        assert_eq!(
            response.fabric_status.unwrap().switches[0].error_message,
            "TLS handshake failed"
        );
    }

    #[test]
    fn config_validation_rejects_duplicate_extra_keys() {
        let entry = rm::ScaleUpFabricStaticConfig {
            config_file_name: NMX_C_SM_CONFIG_FILE.into(),
            key: "ROUTING_MODE".into(),
            value: "value".into(),
        };

        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: vec![entry.clone(), entry],
            ha_config: None,
        };

        let error = validate_scale_up_fabric_config(config)
            .expect_err("duplicate static config should be rejected");

        assert!(error.message().contains("duplicate extra static config"));
    }

    #[test]
    fn config_validation_rejects_ha_until_reconciliation_supports_it() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: Vec::new(),
            ha_config: Some(rm::HaConfig {
                selection_strategy: rm::HaSelectionStrategy::DiagonalPerRack as i32,
                size: 9,
            }),
        };

        let error = validate_scale_up_fabric_config(config)
            .expect_err("HA configuration is not implemented yet");

        assert_eq!(error.code(), tonic::Code::Unimplemented);
        assert!(error.message().contains("config.ha_config"));
    }

    #[test]
    fn config_validation_rejects_ha_size_outside_nmxc_range() {
        for size in [0, 1, 2, 256, u32::MAX] {
            let config = rm_v2::ScaleUpFabricConfig {
                topology_type: "topology-a".into(),
                extra_static_configs: Vec::new(),
                ha_config: Some(rm::HaConfig {
                    selection_strategy: rm::HaSelectionStrategy::SingleRack as i32,
                    size,
                }),
            };

            let error = validate_scale_up_fabric_config(config)
                .expect_err("HA size outside 3 to 255 must be rejected");

            assert_eq!(error.code(), tonic::Code::InvalidArgument, "size {size}");
            assert!(error.message().contains("config.ha_config.size"));
        }
    }

    #[test]
    fn config_validation_accepts_ha_size_at_nmxc_bounds() {
        for size in [3, 255] {
            let config = rm_v2::ScaleUpFabricConfig {
                topology_type: "topology-a".into(),
                extra_static_configs: Vec::new(),
                ha_config: Some(rm::HaConfig {
                    selection_strategy: rm::HaSelectionStrategy::Default as i32,
                    size,
                }),
            };

            // Bounds pass validation and reach the not-yet-implemented HA guard.
            let error = validate_scale_up_fabric_config(config)
                .expect_err("HA reconciliation is not implemented yet");

            assert_eq!(error.code(), tonic::Code::Unimplemented, "size {size}");
        }
    }

    #[test]
    fn config_validation_rejects_ha_without_selection_strategy() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: Vec::new(),
            ha_config: Some(rm::HaConfig {
                selection_strategy: rm::HaSelectionStrategy::Unspecified as i32,
                size: 9,
            }),
        };

        let error =
            validate_scale_up_fabric_config(config).expect_err("HA selection strategy must be set");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("selection_strategy"));
    }

    #[test]
    fn config_validation_rejects_unknown_ha_selection_strategy() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: Vec::new(),
            ha_config: Some(rm::HaConfig {
                selection_strategy: 99,
                size: 9,
            }),
        };

        let error = validate_scale_up_fabric_config(config)
            .expect_err("unknown HA selection strategy must be rejected");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn config_validation_accepts_absent_ha() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: Vec::new(),
            ha_config: None,
        };

        let validated = validate_scale_up_fabric_config(config).expect("absent HA is valid");

        assert!(validated.ha_config.is_none());
    }

    #[test]
    fn config_validation_rejects_a_value_carrying_a_second_directive() {
        let valid = rm::ScaleUpFabricStaticConfig {
            config_file_name: NMX_C_SM_CONFIG_FILE.into(),
            key: "ROUTING_MODE".into(),
            value: "0".into(),
        };

        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: vec![
                valid,
                rm::ScaleUpFabricStaticConfig {
                    config_file_name: NMX_C_SM_CONFIG_FILE.into(),
                    key: "LOG_FLAGS".into(),
                    value: "0\nMNNVL_TOPOLOGY = injected".into(),
                },
            ],
            ha_config: None,
        };

        let error = validate_scale_up_fabric_config(config)
            .expect_err("an embedded newline must fail admission");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("control characters"));

        // The caller should not have to diff the list to find the entry.
        assert!(
            error
                .message()
                .contains("config.extra_static_configs[1].value"),
            "expected the failing entry to be located, got: {}",
            error.message()
        );
    }

    #[test]
    fn config_validation_rejects_a_file_name_escaping_its_directory() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: vec![rm::ScaleUpFabricStaticConfig {
                config_file_name: "../fm_config".into(),
                key: "ROUTING_MODE".into(),
                value: "0".into(),
            }],
            ha_config: None,
        };

        let error = validate_scale_up_fabric_config(config)
            .expect_err("a path-bearing file name must fail admission");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("file basename"));
        assert!(error.message().contains("config.extra_static_configs[0]"));

        // The rejected name is unvetted text; it must not reach the message.
        assert!(
            !error.message().contains(".."),
            "the submitted file name must not be echoed, got: {}",
            error.message()
        );
    }

    #[test]
    fn config_validation_rejects_a_topology_type_carrying_a_second_directive() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a\nROUTING_MODE = 0".into(),
            extra_static_configs: Vec::new(),
            ha_config: None,
        };

        let error = validate_scale_up_fabric_config(config)
            .expect_err("an embedded newline must fail admission");

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert!(error.message().contains("config.topology_type"));
    }

    #[test]
    fn config_validation_rejects_explicit_primary_descriptor_key() {
        let mut primary = rm::NodeInfo {
            node_descriptor: Some(rm::NodeDescriptor {
                attributes: [("fm_config:KEY_A".to_owned(), "1".to_owned())].into(),
            }),
            ..Default::default()
        };

        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: vec![rm::ScaleUpFabricStaticConfig {
                config_file_name: NMX_C_FM_CONFIG_FILE.into(),
                key: "KEY_A".into(),
                value: "0".into(),
            }],
            ha_config: None,
        };

        let error = validate_primary_scale_up_fabric_config(&mut primary, config)
            .expect_err("descriptor and explicit static config must not conflict");

        assert!(error.message().contains("duplicate extra static config"));
    }

    #[test]
    fn v2_normalization_preserves_and_maps_scoped_primary_configs() {
        let mut nodes = Some(rm::NodeSet {
            nodes: vec![rm::NodeInfo {
                r#type: Some(rm::NodeType::SwitchGb200Nvidia as i32),
                node_descriptor: Some(rm::NodeDescriptor {
                    attributes: [
                        ("fm_config:KEY_B".to_owned(), " second ".to_owned()),
                        ("fm_config:KEY_A".to_owned(), " first ".to_owned()),
                        ("unrecognized_metadata".to_owned(), "ignored".to_owned()),
                    ]
                    .into(),
                }),
                ..Default::default()
            }],
        });

        normalize_v2_node_set(&mut nodes).expect("scoped config should survive normalization");

        let mut primary = nodes
            .expect("normalized node set should remain present")
            .nodes
            .remove(0);

        assert_eq!(
            primary
                .node_descriptor
                .as_ref()
                .and_then(|descriptor| descriptor.attributes.get("fm_config:KEY_A"))
                .map(String::as_str),
            Some(" first ")
        );

        assert!(
            !primary
                .node_descriptor
                .as_ref()
                .is_some_and(|descriptor| descriptor
                    .attributes
                    .contains_key("unrecognized_metadata"))
        );

        let config = validate_primary_scale_up_fabric_config(
            &mut primary,
            rm_v2::ScaleUpFabricConfig {
                topology_type: "topology-a".into(),
                extra_static_configs: Vec::new(),
                ha_config: None,
            },
        )
        .expect("scoped primary config should map to static config");

        assert_eq!(
            config.extra_static_configs,
            vec![
                rm::ScaleUpFabricStaticConfig {
                    config_file_name: NMX_C_FM_CONFIG_FILE.into(),
                    key: "KEY_A".into(),
                    value: "first".into(),
                },
                rm::ScaleUpFabricStaticConfig {
                    config_file_name: NMX_C_FM_CONFIG_FILE.into(),
                    key: "KEY_B".into(),
                    value: "second".into(),
                },
            ]
        );
    }

    #[test]
    fn config_validation_rejects_empty_descriptor_fm_config_key() {
        let mut primary = rm::NodeInfo {
            node_descriptor: Some(rm::NodeDescriptor {
                attributes: [("fm_config:".to_owned(), "value".to_owned())].into(),
            }),
            ..Default::default()
        };

        let error = validate_primary_scale_up_fabric_config(
            &mut primary,
            rm_v2::ScaleUpFabricConfig {
                topology_type: "topology-a".into(),
                extra_static_configs: Vec::new(),
                ha_config: None,
            },
        )
        .expect_err("empty descriptor-backed keys must be rejected");

        assert!(
            error
                .message()
                .contains("extra static config file names and keys must be non-empty")
        );
    }

    #[test]
    fn observed_primary_rejects_multiple_enabled_switches() {
        let switches = vec![
            rm::ScaleUpFabricSwitchStatus {
                node_id: "sw-01".into(),
                enabled: true,
                ..Default::default()
            },
            rm::ScaleUpFabricSwitchStatus {
                node_id: "sw-02".into(),
                enabled: true,
                ..Default::default()
            },
        ];

        let error =
            observed_primary_index(&switches).expect_err("multiple enabled switches are invalid");

        assert!(error.contains("sw-01"));
        assert!(error.contains("sw-02"));
    }

    #[test]
    fn reconciled_status_requires_only_the_selected_switch_enabled() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: vec![rm::ScaleUpFabricStaticConfig {
                config_file_name: NMX_C_SM_CONFIG_FILE.into(),
                key: "ROUTING_MODE".into(),
                value: "expected".into(),
            }],
            ha_config: None,
        };

        let mut status = rm::ScaleUpFabricStatus {
            topology_type: config.topology_type.clone(),
            extra_static_configs: config.extra_static_configs.clone(),
            switches: vec![
                rm::ScaleUpFabricSwitchStatus {
                    node_id: "sw-01".into(),
                    enabled: true,
                    ..Default::default()
                },
                rm::ScaleUpFabricSwitchStatus {
                    node_id: "sw-02".into(),
                    enabled: false,
                    ..Default::default()
                },
            ],
        };

        validate_reconciled_scale_up_fabric_status(&status, "sw-01", &config)
            .expect("selected primary should validate");

        status.switches[1].enabled = true;

        let error = validate_reconciled_scale_up_fabric_status(&status, "sw-01", &config)
            .expect_err("a second enabled switch should fail validation");

        assert!(error.contains("non-primary switch"));
    }

    #[test]
    fn reconciled_status_rejects_unreadable_switch() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: Vec::new(),
            ha_config: None,
        };
        let status = rm::ScaleUpFabricStatus {
            topology_type: config.topology_type.clone(),
            switches: vec![
                rm::ScaleUpFabricSwitchStatus {
                    node_id: "sw-01".into(),
                    enabled: true,
                    ..Default::default()
                },
                rm::ScaleUpFabricSwitchStatus {
                    node_id: "sw-02".into(),
                    error_message: "NVUE timeout".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let error = validate_reconciled_scale_up_fabric_status(&status, "sw-01", &config)
            .expect_err("unreadable switch should prevent job completion");

        assert!(error.contains("sw-02"));
        assert!(error.contains("NVUE timeout"));
    }

    #[tokio::test]
    async fn static_config_with_embedded_equals_matches_and_passes_readback() {
        let config = rm_v2::ScaleUpFabricConfig {
            topology_type: "topology-a".into(),
            extra_static_configs: vec![rm::ScaleUpFabricStaticConfig {
                config_file_name: "custom_config".into(),
                key: "owned".into(),
                value: "a=b".into(),
            }],
            ha_config: None,
        };

        for (content, matches) in [("owned a=b\n", true), ("owned a=c\n", false)] {
            let response = FakeNmxc::static_config_files_response(&[
                (
                    NMX_C_FM_CONFIG_FILE,
                    &format!("{NMX_C_TOPOLOGY_KEY} topology-a\n"),
                ),
                (NMX_C_SM_CONFIG_FILE, ""),
                ("custom_config", content),
            ]);

            let mut client = FakeNmxc {
                get_static_config_results: VecDeque::from([Ok(response.clone()), Ok(response)]),
                ..FakeNmxc::default()
            };

            let matched =
                RackManagerServiceImpl::nmx_config_matches(&mut client, &config, "test-gateway")
                    .await;

            let (topology_type, extra_static_configs) =
                read_nmx_fabric_config(&mut client, &["custom_config"], "test-gateway")
                    .await
                    .expect("configuration files should be readable");

            assert_eq!(matched, matches, "{content:?}");
            assert_eq!(extra_static_configs.len(), 1);
            assert_eq!(extra_static_configs[0].config_file_name, "custom_config");
            assert_eq!(extra_static_configs[0].key, "owned");

            assert_eq!(
                extra_static_configs[0].value,
                if matches { "a=b" } else { "a=c" }
            );

            let status = rm::ScaleUpFabricStatus {
                topology_type,
                extra_static_configs,
                switches: vec![rm::ScaleUpFabricSwitchStatus {
                    node_id: "sw-01".into(),
                    enabled: true,
                    ..Default::default()
                }],
            };

            let result = validate_reconciled_scale_up_fabric_status(&status, "sw-01", &config);

            if matches {
                result.expect("matching parsed configuration should pass readback");
            } else {
                assert_eq!(
                    result.unwrap_err(),
                    "NMX Controller static config readback mismatch for custom_config/owned"
                );
            }
        }
    }

    #[tokio::test]
    async fn full_config_read_includes_requested_files_and_sorts_entries() {
        let response = FakeNmxc::static_config_files_response(&[
            (
                NMX_C_FM_CONFIG_FILE,
                &format!("{NMX_C_TOPOLOGY_KEY}=topology-a\nzeta=2\n"),
            ),
            (NMX_C_SM_CONFIG_FILE, "alpha 1\n"),
            ("custom_config", "beta=3\n"),
        ]);

        let mut client = FakeNmxc {
            get_static_config_results: VecDeque::from([Ok(response)]),
            ..FakeNmxc::default()
        };

        let (topology, entries) =
            read_nmx_fabric_config(&mut client, &["custom_config"], "test-gateway")
                .await
                .expect("full config read should succeed");

        assert_eq!(topology, "topology-a");
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].key, "beta");
        assert_eq!(entries[1].key, "zeta");
        assert_eq!(entries[2].key, "alpha");

        assert_eq!(
            client.get_static_config_file_calls,
            vec![vec![
                NMX_C_FM_CONFIG_FILE.to_owned(),
                NMX_C_SM_CONFIG_FILE.to_owned(),
                "custom_config".to_owned(),
            ]]
        );
    }

    #[tokio::test]
    async fn static_config_update_supports_non_topology_entries() {
        let mut client = FakeNmxc {
            get_static_config_results: VecDeque::from([
                Ok(FakeNmxc::static_config_response(
                    NMX_C_SM_CONFIG_FILE,
                    "ROUTING_MODE",
                    "old",
                )),
                Ok(FakeNmxc::static_config_response(
                    NMX_C_SM_CONFIG_FILE,
                    "ROUTING_MODE",
                    "new",
                )),
            ]),
            set_results: VecDeque::from([Ok(FakeNmxc::success_return_code())]),
            ..FakeNmxc::default()
        };

        let entry = StaticConfigEntry::new(NMX_C_SM_CONFIG_FILE, "ROUTING_MODE", "new")
            .expect("valid static config entry");

        let result = set_nmx_static_config(&mut client, &entry, "test-gateway").await;

        assert_eq!(result, NmxSetStaticConfigResult::SetSucceeded);
        assert_eq!(client.set_calls[0].2, "new");
        assert_eq!(client.set_calls[0].3, "test-gateway");
    }
}
