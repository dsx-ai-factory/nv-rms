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

//! Cluster application state, manager actions, and gRPC/gNMI health workflows.

use std::time::Duration;

use super::super::validation::is_valid_identifier;
use super::super::{SwitchGb200Nvidia, config};
use super::RETRY_WAIT_DELAY;
use crate::transport::http_client::HttpClient;
use crate::utilities::error::{ErrorCode, Result, RmsError};
use crate::utilities::insert_json_field;

use nvswitch_cli::{ClusterApp as CliClusterApp, ManagerEncryption, NvCommand};
use nvue_client::ClientError;
use nvue_client::DEFAULT_TIMEOUT as NVUE_DEFAULT_TIMEOUT;
use nvue_client::cluster::{
    Cluster, ClusterApp, ClusterAppManager, ClusterAppManagerState, ClusterAppManagerUpdateRequest,
    ClusterAppStartRequest, ClusterAppStopRequest, ClusterState, NMX_CONTROLLER_APP_NAME,
    NmxcConnection, NmxcConnectionState, app_endpoint, app_manager_endpoint,
};
use serde::Deserialize;
use serde_json::Value;

/// Outcome of waiting for a cluster app to accept NVUE manager updates.
///
/// NVUE does not always report the fields that carry app readiness, so an app
/// that is not ready and an app whose readiness cannot be observed are distinct
/// results. Callers pick their own policy for each: a caller about to submit a
/// manager configuration update fails on `Exhausted` and proceeds through
/// `NotObservable`.
enum ClusterAppManagerReadiness {
    /// NVUE reported the cluster and the app ready, with the app status and the
    /// raw status response that proved it.
    Ready(ClusterApp, Value),

    /// Readiness could not be read, because either:
    /// 1. NVUE reported neither app status nor control-plane state,
    /// 2. the cluster or app read itself failed, or
    /// 3. the app reported ready while the cluster reported no NMX-C connection.
    ///
    /// The caller proceeds and lets the manager request surface any error.
    NotObservable,

    /// NVUE kept reporting the app transitional until the retry budget ran out.
    Exhausted,
}

/// Manager configuration and reachability of the external gRPC port.
struct ExternalGrpcStatus {
    manager_state: ClusterAppManagerState,
    grpc_port: u16,
    port_reachable: bool,

    /// The complete NVUE response, including fields absent from the typed model.
    raw_manager_response: Value,
}

impl ExternalGrpcStatus {
    /// Builds the status response, preserving the complete NVUE manager object.
    fn into_json(self, app_name: &str, target_switch: &str) -> Value {
        let grpc_enabled = self.manager_state != ClusterAppManagerState::Disabled;

        serde_json::json!({
            "app_name": app_name,
            "target_switch": target_switch,
            "grpc_status": self.raw_manager_response,
            "port_connectivity": {
                "reachable": self.port_reachable,
                "port": self.grpc_port,
            },
            "summary": {
                "grpc_enabled": grpc_enabled,
                "port_reachable": self.port_reachable,
                "ready_for_external_clients": grpc_enabled && self.port_reachable,
            },
        })
    }
}

async fn test_port_connectivity(
    hostname: &str,
    target_port: u16,
    timeout: Duration,
) -> Result<bool> {
    let probe = HttpClient::new(hostname, target_port, "", "", false, false)?;

    match probe.get("/", timeout).await {
        Ok(_) => Ok(true),
        Err(e) if e.code == ErrorCode::ConnectionRefused || e.code == ErrorCode::Timeout => {
            Ok(false)
        }
        // For gRPC ports, a non-HTTP response still means the port is
        // reachable — only ConnectionRefused/Timeout mean truly unreachable.
        Err(_) => Ok(true),
    }
}

fn cluster_enabled_for_app_manager_action(cluster: &Cluster) -> bool {
    cluster
        .state
        .as_deref()
        .is_some_and(|state| ClusterState::try_from(state) == Ok(ClusterState::Enabled))
}

fn app_ready_for_manager_action(app: &ClusterApp) -> bool {
    // Do not require `manager.state` here. If runtime state is ready but the
    // manager field is absent, the caller should attempt the SSH action instead
    // of waiting for a field that NVUE may not expose yet.
    app.status.as_deref() == Some("ok")
        || app
            .control_plane_state()
            .is_some_and(|state| state.is_ready_for_manager_action())
}

fn app_waiting_for_manager_action(app: &ClusterApp) -> bool {
    !app_ready_for_manager_action(app) && (app.status.is_some() || app.addition_info.is_some())
}

fn app_manager_reached_state(app: &ClusterApp, desired: &str) -> bool {
    app.manager_state().is_some_and(|state| {
        state == desired
            || (desired == ClusterAppManagerState::Enabled.as_str()
                && matches!(
                    ClusterAppManagerState::try_from(state),
                    Ok(ClusterAppManagerState::Start | ClusterAppManagerState::Active)
                ))
    })
}

pub fn grpc_port_for_app(app_name: &str) -> u16 {
    match app_name {
        "nmx-telemetry" => config::GRPC_PORT_NMX_TELEMETRY,
        "nmx-controller" => config::GRPC_PORT_NMX_CONTROLLER,
        _ => config::GRPC_PORT_NMX_CONTROLLER,
    }
}

/// Extract the HTTP status code embedded in an NVUE error message.
///
/// NVUE HTTP failures surface as `... returned <status>` (see
/// `nvue_client::ClientError::HttpStatus`), and the action wrapper preserves
/// that text, so the numeric status is recoverable from the message even
/// though the wrapper flattens the error code to `Internal`.
fn nvue_http_status_from_message(message: &str) -> Option<u16> {
    const MARKER: &str = "returned ";
    let start = message.find(MARKER)? + MARKER.len();
    let digits: String = message[start..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

/// True when a failed NVUE manager-encryption `@update` is a definitive
/// client-side rejection that must surface rather than be masked by the SSH
/// cert-install backstop.
///
/// The backstop exists only for the mTLS-bootstrap window where the NVUE
/// channel itself is unavailable or mid-transition -- connectivity loss, a TLS
/// handshake failure, or a 401/403 while RMS's outbound client identity is not
/// yet trusted -- plus transient server-side (5xx) errors. A non-transient
/// HTTP 4xx (e.g. 400 malformed body, 404 unknown app, 409 encryption already
/// set) or a failed action job means NVUE itself rejected the request; the SSH
/// nvCLI form carries the same semantics and could paper over the real API
/// problem, so those surface directly instead of triggering the fallback.
fn is_nonretryable_encryption_bind_error(err: &RmsError) -> bool {
    // Typed client-side rejections raised before or independent of an HTTP
    // status (e.g. argument validation in the action helper itself).
    if matches!(
        err.code,
        ErrorCode::InvalidArgument
            | ErrorCode::NotFound
            | ErrorCode::AlreadyExists
            | ErrorCode::FailedPrecondition
    ) {
        return true;
    }

    let message = err.message.to_ascii_lowercase();

    // A failed NVUE action job is a definitive rejection, not a transport blip.
    if message.contains("failed with state") {
        return true;
    }

    // Non-transient client HTTP 4xx must surface. 401/403 (RMS not yet trusted
    // during the mTLS transition) and 408 (request timeout) stay eligible for
    // the backstop, as do 5xx server errors and connectivity failures.
    match nvue_http_status_from_message(&message) {
        Some(status) => (400..500).contains(&status) && !matches!(status, 401 | 403 | 408),
        None => false,
    }
}

impl SwitchGb200Nvidia {
    /// Requires app absence (HTTP 404), or explicit stopped runtime without a
    /// contradictory ready observation and with an explicitly down NMX-C connection.
    /// Transport errors and missing fields cannot establish controller shutdown.
    pub(super) async fn wait_for_cluster_controller_stopped(&self) -> Result<()> {
        let nvue = self.nvue_client()?;

        for attempt in 0..=config::MAX_RETRY_ATTEMPTS {
            let app = match nvue
                .get_cluster_app(NMX_CONTROLLER_APP_NAME, NVUE_DEFAULT_TIMEOUT)
                .await
            {
                Ok(app) => app,
                Err(ClientError::HttpStatus { status: 404, .. }) => return Ok(()),
                Err(error) => return Err(error.into()),
            };

            if app.is_stopped() && !app_ready_for_manager_action(&app) {
                let cluster = nvue.get_cluster(NVUE_DEFAULT_TIMEOUT).await?;

                if cluster.nmxc_conn.as_ref().and_then(NmxcConnection::state)
                    == Some(NmxcConnectionState::Down.as_str())
                {
                    return Ok(());
                }
            }

            if attempt < config::MAX_RETRY_ATTEMPTS {
                tokio::time::sleep(RETRY_WAIT_DELAY).await;
            }
        }

        Err(RmsError::new(
            ErrorCode::Timeout,
            "cluster controller stopped state was not verified",
        ))
    }

    /// Builds the typed readiness view while preserving the augmented status response.
    ///
    /// `ClusterApp` intentionally ignores RMS reporting fields such as `installed`.
    /// A not-found sentinel therefore follows the unknown-readiness fallback, while
    /// callers still receive the original response containing `installed: false`.
    async fn read_cluster_app_status(&self, app_name: &str) -> Result<(ClusterApp, Value)> {
        let response = self.get_cluster_apps_status(app_name).await?;

        let app = serde_json::from_value(response.clone()).map_err(|error| {
            RmsError::internal(format!(
                "invalid NVUE cluster application response for '{app_name}': {error}"
            ))
        })?;

        Ok((app, response))
    }

    pub(crate) async fn get_cluster_app_manager_leaf(
        &self,
        app_name: &str,
        leaf: &str,
    ) -> Result<Value> {
        if !is_valid_identifier(app_name) || !is_valid_identifier(leaf) {
            return Err(RmsError::invalid_argument(format!(
                "invalid cluster app manager path: {app_name}/{leaf}"
            )));
        }

        self.nvue_http_get(
            &format!("/nvue_v1/cluster/apps/{app_name}/manager/{leaf}"),
            HttpClient::DEFAULT_TIMEOUT,
        )
        .await
    }

    pub async fn get_cluster_apps_status(&self, app_name: &str) -> Result<Value> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid app name: {app_name}"
            )));
        }

        match self
            .nvue_http_get(
                &format!("/nvue_v1/cluster/apps/{app_name}"),
                HttpClient::DEFAULT_TIMEOUT,
            )
            .await
        {
            Ok(mut result) => {
                let status = result
                    .get("status")
                    .and_then(|v| v.as_str())
                    .unwrap_or_default()
                    .to_owned();

                insert_json_field(&mut result, "installed", serde_json::json!(true));

                insert_json_field(
                    &mut result,
                    "health_status",
                    serde_json::json!(if status == "ok" { "green" } else { "red" }),
                );

                let status_description = if status == "ok" {
                    serde_json::json!(format!("{app_name} is running and healthy"))
                } else {
                    serde_json::json!(format!("{app_name} status: {status}"))
                };

                insert_json_field(&mut result, "status_description", status_description);

                Ok(result)
            }
            Err(e) if e.code == ErrorCode::NotFound => Ok(serde_json::json!({
                "installed": false,
                "health_status": "unknown",
                "status_description": format!("App {app_name} is not installed"),
            })),
            Err(e) => Err(e),
        }
    }

    /// Sets external-client gRPC exposure through the NVUE manager `@update` action.
    ///
    /// A disable request skips the action only when the manager explicitly reports
    /// disabled. Failed reads are logged and leave the manager state unknown;
    /// reconciliation continues without assuming the port is closed.
    pub async fn enable_grpc_for_external_clients(
        &self,
        app_name: &str,
        enabled: bool,
    ) -> Result<Value> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid app name: {app_name}"
            )));
        }

        let desired_manager_state = if enabled { "enabled" } else { "disabled" };

        let target_switch = self.require_host_endpoint()?.ip_address.clone();

        {
            tracing::info!(node = %self.id, app_name, enabled, "enable_grpc_for_external_clients");

            let current_status = self
                .read_external_grpc_status(app_name, &target_switch)
                .await;

            if let Err(error) = &current_status {
                tracing::warn!(
                    node = %self.id,
                    app_name,
                    target_switch,
                    enabled,
                    error_code = %error.code,
                    error = %error.message,
                    "failed to read external-client gRPC state; continuing with unknown manager state"
                );
            }

            if let Ok(current_status) = current_status {
                if enabled
                    && current_status.manager_state != ClusterAppManagerState::Disabled
                    && current_status.port_reachable
                {
                    tracing::info!(node = %self.id, "gRPC already enabled, skipping");
                    return Ok(current_status.into_json(app_name, &target_switch));
                }

                if !enabled && current_status.manager_state == ClusterAppManagerState::Disabled {
                    tracing::info!(node = %self.id, "gRPC already disabled, skipping");
                    return Ok(current_status.into_json(app_name, &target_switch));
                }
            }
        }

        if enabled {
            match self
                .wait_for_cluster_app_manager_action_ready(app_name)
                .await?
            {
                ClusterAppManagerReadiness::Ready(status, response)
                    if app_manager_reached_state(&status, desired_manager_state) =>
                {
                    return Ok(response);
                }
                ClusterAppManagerReadiness::Ready(..) => {}
                ClusterAppManagerReadiness::NotObservable
                | ClusterAppManagerReadiness::Exhausted => {
                    tracing::warn!(
                        node = %self.id,
                        app_name,
                        "cluster app manager-action readiness was not observed; attempting action"
                    );
                }
            }
        }

        self.run_cluster_app_manager_action(app_name, desired_manager_state)
            .await?;

        for attempt in 0..=config::MAX_RETRY_ATTEMPTS {
            if let Ok((status, response)) = self.read_cluster_app_status(app_name).await
                && app_manager_reached_state(&status, desired_manager_state)
            {
                return Ok(response);
            }

            if attempt < config::MAX_RETRY_ATTEMPTS {
                tokio::time::sleep(RETRY_WAIT_DELAY).await;
            }
        }

        Err(RmsError::internal(format!(
            "gRPC manager for {app_name} did not reach {desired_manager_state}"
        )))
    }

    async fn wait_for_cluster_app_manager_action_ready(
        &self,
        app_name: &str,
    ) -> Result<ClusterAppManagerReadiness> {
        // NVOS can report the cluster enabled before the app manager callback
        // accepts manager actions. Wait only while NVUE reports an explicit
        // transitional state, and tell the caller which of the two non-ready
        // outcomes it got so it can pick its own failure policy.
        let mut start_requested = false;

        for attempt in 0..=config::MAX_RETRY_ATTEMPTS {
            let should_wait = match self
                .nvue_client()?
                .get_cluster(NVUE_DEFAULT_TIMEOUT)
                .await
                .map_err(RmsError::from)
            {
                Ok(cluster) if !cluster_enabled_for_app_manager_action(&cluster) => true,
                Ok(cluster) => {
                    let cluster_ready = cluster.is_ready_for_app_manager_action();

                    // `cluster_ready` also requires `nmxc-conn == up`. An app
                    // that already reports `status: ok` accepts manager
                    // updates via its own configCallback even while that
                    // connection is still down. Other ready control-plane
                    // states still wait for the connection.
                    let nmxc_conn_pending = cluster
                        .nmxc_conn
                        .as_ref()
                        .and_then(NmxcConnection::state)
                        .is_some_and(|state| {
                            NmxcConnectionState::try_from(state) != Ok(NmxcConnectionState::Up)
                        });

                    match self.read_cluster_app_status(app_name).await {
                        Ok((app_status, response))
                            if app_status.status.as_deref() == Some("ok")
                                || (cluster_ready && app_ready_for_manager_action(&app_status)) =>
                        {
                            return Ok(ClusterAppManagerReadiness::Ready(app_status, response));
                        }
                        Ok((app_status, _)) if app_status.is_stopped() => {
                            if !start_requested {
                                tracing::info!(
                                    node = %self.id,
                                    app_name,
                                    "starting stopped cluster app before manager action"
                                );

                                self.start_cluster_app(app_name).await?;

                                start_requested = true;
                            }

                            true
                        }
                        Ok((app_status, _)) => {
                            nmxc_conn_pending || app_waiting_for_manager_action(&app_status)
                        }
                        Err(error) => {
                            tracing::debug!(
                                node = %self.id,
                                app_name,
                                error = %error.message,
                                "cluster app readiness was not observable before manager action"
                            );

                            nmxc_conn_pending
                        }
                    }
                }
                Err(error) => {
                    tracing::debug!(
                        node = %self.id,
                        app_name,
                        error = %error.message,
                        "cluster readiness was not observable before manager action"
                    );

                    false
                }
            };

            if !should_wait {
                return Ok(ClusterAppManagerReadiness::NotObservable);
            }

            if attempt < config::MAX_RETRY_ATTEMPTS {
                tokio::time::sleep(RETRY_WAIT_DELAY).await;
            }
        }

        if start_requested {
            return Err(RmsError::internal(format!(
                "cluster app {app_name} did not become ready after start"
            )));
        }

        Ok(ClusterAppManagerReadiness::Exhausted)
    }

    /// Waits for `app_name` to accept NVUE manager updates, failing when it
    /// stays unready.
    ///
    /// NVOS applies a cluster-app manager field update (`certificate`,
    /// `ca-certificate`, `encryption`) by writing `user_config.json` and then
    /// POSTing the app's own `configCallback` URL, so the update fails with
    /// `CallBack to nmx app manager failed` while the app is still starting,
    /// even once the manager state has converged to `enabled`. The app status
    /// NVOS derives from that app's health-check callback is the closest signal
    /// RMS has that the configuration callback will be accepted, so waiting on
    /// it holds back an update the app cannot yet service.
    ///
    /// The wait is best-effort in one direction. When readiness cannot be read
    /// at all, because NVUE reports none of the fields it is read from or
    /// because the cluster or app read fails, the update is submitted anyway
    /// and NVUE remains the authoritative source of the failure.
    pub(crate) async fn require_cluster_app_manager_action_ready(
        &self,
        app_name: &str,
    ) -> Result<()> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid app name: {app_name}"
            )));
        }

        match self
            .wait_for_cluster_app_manager_action_ready(app_name)
            .await?
        {
            ClusterAppManagerReadiness::Ready(..) => Ok(()),
            ClusterAppManagerReadiness::NotObservable => {
                tracing::warn!(
                    node = %self.id,
                    app_name,
                    "cluster app readiness was not observable; submitting manager \
                     configuration anyway"
                );

                Ok(())
            }
            ClusterAppManagerReadiness::Exhausted => Err(RmsError::internal(format!(
                "cluster app {app_name} did not become ready for manager configuration"
            ))),
        }
    }

    /// Starts a stopped cluster app through the NVUE `@start` action
    /// (`POST /cluster/apps/<app>`), replacing the former
    /// `nv action start cluster apps <app>` SSH command. The action job, when
    /// returned, is polled to completion with a bounded timeout.
    pub(crate) async fn start_cluster_app(&self, app_name: &str) -> Result<()> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid cluster app name: {app_name}"
            )));
        }

        let endpoint = app_endpoint(app_name);
        let payload = serde_json::to_value(ClusterAppStartRequest::new()).map_err(|e| {
            RmsError::internal(format!("failed to serialize cluster app start action: {e}"))
        })?;

        self.nvue_run_action_payload(&endpoint, "@start", payload)
            .await
    }

    /// Sets the cluster-app manager state (`enabled`/`disabled`) through the
    /// NVUE `@update` action (`POST /cluster/apps/<app>/manager`), replacing the
    /// former `nv action update cluster apps <app> manager <state>` SSH command.
    async fn run_cluster_app_manager_action(&self, app_name: &str, desired: &str) -> Result<()> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid cluster app name: {app_name}"
            )));
        }

        let endpoint = app_manager_endpoint(app_name);
        let payload =
            serde_json::to_value(ClusterAppManagerUpdateRequest::new(desired)).map_err(|e| {
                RmsError::internal(format!(
                    "failed to serialize cluster app manager update: {e}"
                ))
            })?;

        self.nvue_run_action_payload(&endpoint, "@update", payload)
            .await
    }

    /// Updates a single cluster-app manager field through the NVUE `@update`
    /// action (`POST /cluster/apps/<app>/manager/<field>`), replacing the former
    /// `nv action update cluster apps <app> manager <field> <value>` SSH command.
    ///
    /// `field` is the NVUE path segment under `/manager`; `param_key` is the
    /// NVUE action parameter name that carries `value`. They are usually the
    /// same, but not always: in NVOS `cue_cluster_v1` the `encryption` segment
    /// binds its value from a `mode` parameter (the action token is `<mode>`),
    /// so the parameter name is passed explicitly rather than assumed equal to
    /// the segment.
    pub(crate) async fn run_cluster_app_manager_field_action(
        &self,
        app_name: &str,
        field: &str,
        param_key: &str,
        value: &str,
    ) -> Result<()> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid cluster app name: {app_name}"
            )));
        }

        // `field` is a URL path segment and `param_key` is a JSON key, so both
        // must be restricted identifiers; `value` only needs to be present.
        if !is_valid_identifier(field) {
            return Err(RmsError::invalid_argument(format!(
                "invalid cluster app manager field: {field}"
            )));
        }

        if !is_valid_identifier(param_key) {
            return Err(RmsError::invalid_argument(format!(
                "invalid cluster app manager parameter: {param_key}"
            )));
        }

        if value.is_empty() {
            return Err(RmsError::invalid_argument(
                "cluster app manager field value must be non-empty",
            ));
        }

        let endpoint = format!("{}/{field}", app_manager_endpoint(app_name));
        let parameters = serde_json::json!({ param_key: value });

        self.nvue_start_action(&endpoint, "@update", parameters)
            .await
    }

    /// Binds the cluster app manager encryption mode to mTLS, preferring the
    /// typed NVUE `@update` action and falling back to SSH nvCLI on failure.
    ///
    /// This is the manager-encryption step of cert installation. During mTLS
    /// bootstrap the NVUE channel can be unavailable or mid-transition (RMS's
    /// outbound client identity only joins the verified transport once the
    /// switch enables mTLS), so an SSH backstop is retained specifically for
    /// this step. The fallback is explicit, logged, and self-contained in
    /// [`Self::run_cluster_app_manager_encryption_ssh_fallback`] so it can be
    /// removed on its own once NVOS guarantees the NVUE manager-encryption
    /// action is available throughout the cert-install transition.
    pub(crate) async fn bind_cluster_app_manager_encryption_mtls(
        &self,
        app_name: &str,
    ) -> Result<()> {
        match self
            .run_cluster_app_manager_field_action(app_name, "encryption", "mode", "mtls")
            .await
        {
            Ok(()) => Ok(()),
            // A definitive NVUE rejection (non-transient client 4xx or a failed
            // action job) is surfaced directly: the SSH backstop shares the same
            // semantics and would otherwise mask a real NVUE API problem.
            Err(error) if is_nonretryable_encryption_bind_error(&error) => {
                tracing::warn!(
                    node = %self.id,
                    app_name,
                    error = %error.message,
                    "NVUE encryption bind rejected by switch; surfacing error without SSH backstop"
                );

                Err(error)
            }
            // Transport/transient failure (connectivity loss, TLS handshake, an
            // untrusted 401/403 during the mTLS transition, or a 5xx): fall back
            // to the SSH nvCLI backstop, which does not depend on the NVUE
            // channel that may still be mid-transition.
            Err(error) => {
                tracing::warn!(
                    node = %self.id,
                    app_name,
                    error = %error.message,
                    "NVUE encryption bind failed (transport/transient); retrying via SSH nvCLI (cert-install backstop)"
                );

                self.run_cluster_app_manager_encryption_ssh_fallback(
                    app_name,
                    ManagerEncryption::Mtls,
                )
                .await
            }
        }
    }

    /// SSH backstop for the manager-encryption bind used during cert
    /// installation, reproducing the pre-NVUE nvCLI command
    /// `nv action update cluster apps <app> manager encryption <mode>`.
    ///
    /// Kept isolated and separately removable; see
    /// [`Self::bind_cluster_app_manager_encryption_mtls`] for why the SSH path
    /// is retained only for this step.
    async fn run_cluster_app_manager_encryption_ssh_fallback(
        &self,
        app_name: &str,
        encryption: ManagerEncryption,
    ) -> Result<()> {
        let app = CliClusterApp::new(app_name)?;

        self.nv_cli()
            .await?
            .run(NvCommand::cluster_app_manager_encryption(&app, encryption)?)
            .await?;

        Ok(())
    }

    pub async fn restart_cluster_app(&self, app_name: &str) -> Result<()> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid app name: {app_name}"
            )));
        }

        let endpoint = app_endpoint(app_name);

        let stop_payload = serde_json::to_value(ClusterAppStopRequest::new()).map_err(|e| {
            RmsError::internal(format!("failed to serialize cluster app stop action: {e}"))
        })?;

        let start_payload = serde_json::to_value(ClusterAppStartRequest::new()).map_err(|e| {
            RmsError::internal(format!("failed to serialize cluster app start action: {e}"))
        })?;

        // Each leg POSTs the NVUE action and, when the switch returns an action
        // job, waits for it to complete (or fail/exhaust) via
        // nvue_run_action_payload rather than sleeping a fixed interval.
        tracing::info!(node = %self.id, app_name, "restart_cluster_app: stop via NVUE");
        self.nvue_run_action_payload(&endpoint, "@stop", stop_payload)
            .await?;

        tracing::info!(node = %self.id, app_name, "restart_cluster_app: start via NVUE");
        self.nvue_run_action_payload(&endpoint, "@start", start_payload)
            .await?;

        Ok(())
    }

    /// Reads the external gRPC manager setting and probes its port.
    ///
    /// Failed manager reads and missing or invalid manager states return an error.
    pub async fn check_grpc_status(&self, app_name: &str, target_switch: &str) -> Result<Value> {
        let status = self
            .read_external_grpc_status(app_name, target_switch)
            .await?;

        Ok(status.into_json(app_name, target_switch))
    }

    async fn read_external_grpc_status(
        &self,
        app_name: &str,
        target_switch: &str,
    ) -> Result<ExternalGrpcStatus> {
        if !is_valid_identifier(app_name) {
            return Err(RmsError::invalid_argument(format!(
                "invalid app name: {app_name}"
            )));
        }

        if target_switch.is_empty() {
            return Err(RmsError::invalid_argument(
                "target switch name cannot be empty",
            ));
        }

        let grpc_port = grpc_port_for_app(app_name);
        let endpoint = format!("/nvue_v1/cluster/apps/{app_name}/manager");

        let raw_manager_response = self
            .nvue_http_get(&endpoint, HttpClient::DEFAULT_TIMEOUT)
            .await?;

        // Reject arrays because Serde also accepts positional arrays for structs.
        if !raw_manager_response.is_object() {
            return Err(RmsError::internal(format!(
                "NVUE manager response for '{app_name}' must be an object"
            )));
        }

        let manager = ClusterAppManager::deserialize(&raw_manager_response).map_err(|error| {
            RmsError::internal(format!(
                "invalid NVUE manager response for '{app_name}': {error}"
            ))
        })?;

        let state_name = manager.state().ok_or_else(|| {
            RmsError::internal(format!(
                "NVUE manager response for '{app_name}' has no string state"
            ))
        })?;

        let manager_state = ClusterAppManagerState::try_from(state_name).map_err(|error| {
            RmsError::internal(format!(
                "invalid NVUE manager state for '{app_name}': {error}"
            ))
        })?;

        let port_reachable =
            test_port_connectivity(target_switch, grpc_port, Duration::from_secs(10))
                .await
                .unwrap_or(false);

        if port_reachable {
            tracing::info!("gRPC port {} is reachable", grpc_port);
        } else {
            tracing::info!("gRPC port {} is not reachable", grpc_port);
        }

        Ok(ExternalGrpcStatus {
            manager_state,
            grpc_port,
            port_reachable,
            raw_manager_response,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::{
        ClusterAppManagerReadiness, is_nonretryable_encryption_bind_error,
        nvue_http_status_from_message,
    };
    use crate::nodes::switch_gb200_nvidia::{SwitchGb200Nvidia, config};
    use crate::utilities::error::{ErrorCode, RmsError};

    use serde_json::{Value, json};
    use tracing::instrument::WithSubscriber;
    use wiremock::matchers::{body_json, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    #[tokio::test]
    async fn external_grpc_status_preserves_manager_diagnostics() {
        let server = MockServer::start().await;
        let manager_response = json!({"state": "disabled", "encryption": "mtls"});

        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster/apps/nmx-controller/manager"))
            .respond_with(ResponseTemplate::new(200).set_body_json(&manager_response))
            .expect(1)
            .mount(&server)
            .await;

        let status = SwitchGb200Nvidia::for_test(&server.uri())
            .check_grpc_status("nmx-controller", &server.uri())
            .await
            .expect("a disabled manager has a valid status response");

        assert_eq!(
            status,
            json!({
                "app_name": "nmx-controller",
                "target_switch": server.uri(),
                "grpc_status": manager_response,
                "port_connectivity": {"reachable": false, "port": 9370},
                "summary": {
                    "grpc_enabled": false,
                    "port_reachable": false,
                    "ready_for_external_clients": false,
                },
            })
        );
    }

    #[tokio::test]
    async fn disable_grpc_attempts_action_when_manager_state_is_unknown() {
        for manager_response in [
            ResponseTemplate::new(503),
            ResponseTemplate::new(200).set_body_json(json!({})),
            ResponseTemplate::new(200).set_body_json(json!({"state": 5})),
            ResponseTemplate::new(200).set_body_json(json!({"state": "unknown"})),
            ResponseTemplate::new(200).set_body_json(json!(["disabled"])),
        ] {
            let server = MockServer::start().await;

            Mock::given(method("GET"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller/manager"))
                .respond_with(manager_response)
                .expect(2)
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller/manager"))
                .and(body_json(json!({"@update": {
                    "state": "start", "parameters": {"state": "disabled"}
                }})))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
                .expect(1)
                .mount(&server)
                .await;

            mock_controller_runtime(&server, json!({"manager": {"state": "disabled"}}), 1).await;

            let switch = SwitchGb200Nvidia::for_test(&server.uri());

            let error = switch
                .check_grpc_status("nmx-controller", &server.uri())
                .await
                .expect_err("an unreadable manager state must remain unknown");

            let logs = tempfile::NamedTempFile::new().expect("create log capture");

            let subscriber = tracing_subscriber::fmt()
                .json()
                .without_time()
                .with_max_level(tracing::Level::WARN)
                .with_writer(Arc::new(logs.reopen().expect("open log capture writer")))
                .finish();

            switch
                .enable_grpc_for_external_clients("nmx-controller", false)
                .with_subscriber(subscriber)
                .await
                .expect("disable must be attempted and confirmed after an unknown state");

            let output = std::fs::read_to_string(logs.path()).expect("read captured logs");

            let warning = output
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).expect("a JSON log event"))
                .find(|event| {
                    event["fields"]["message"]
                        == "failed to read external-client gRPC state; continuing with unknown manager state"
                })
                .expect("an unknown manager state must be logged");

            let fields = &warning["fields"];

            assert_eq!(warning["level"], "WARN");
            assert_eq!(fields["node"], switch.id);
            assert_eq!(fields["app_name"], "nmx-controller");
            assert_eq!(fields["target_switch"], server.uri());
            assert_eq!(fields["enabled"], false);
            assert_eq!(fields["error_code"], error.code.to_string());
            assert_eq!(fields["error"], error.message);
        }
    }

    #[tokio::test]
    async fn disable_grpc_returns_error_when_action_or_state_confirmation_fails() {
        for disable_response_status in [503, 200] {
            let server = MockServer::start().await;

            Mock::given(method("GET"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller/manager"))
                .respond_with(ResponseTemplate::new(503))
                .expect(1)
                .mount(&server)
                .await;

            Mock::given(method("POST"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller/manager"))
                .respond_with(
                    ResponseTemplate::new(disable_response_status).set_body_json(json!({})),
                )
                .expect(1)
                .mount(&server)
                .await;

            Mock::given(method("GET"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "manager": {"state": "enabled"}
                })))
                .mount(&server)
                .await;

            SwitchGb200Nvidia::for_test(&server.uri())
                .enable_grpc_for_external_clients("nmx-controller", false)
                .await
                .expect_err("a failed action or unconfirmed disabled state must return an error");
        }
    }

    async fn mock_controller_runtime(server: &MockServer, runtime: Value, reads: u64) {
        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster/apps/nmx-controller"))
            .respond_with(ResponseTemplate::new(200).set_body_json(runtime))
            .up_to_n_times(reads)
            .expect(reads)
            .mount(server)
            .await;
    }

    async fn mock_controller_connection(server: &MockServer, connection: Value, reads: u64) {
        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"nmxc-conn": connection})),
            )
            .expect(reads)
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn manager_readiness_recovers_after_activation_start_fails() {
        for stopped_runtime in [
            json!({"status": "stopped"}),
            json!({
                "status": "not ok",
                "reason": "stopped by user",
                "addition-info": "CONTROL_PLANE_STATE_UNDEFINED",
            }),
            json!({"addition-info": "CONTROL_PLANE_STATE_STOPPED"}),
        ] {
            let server = MockServer::start().await;
            let stopped = Arc::new(AtomicBool::new(false));
            let start_attempts = Arc::new(AtomicUsize::new(0));

            Mock::given(method("GET"))
                .and(path("/nvue_v1/cluster"))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(json!({"state": "enabled", "nmxc-conn": "down"})),
                )
                .mount(&server)
                .await;

            let runtime_stopped = Arc::clone(&stopped);

            Mock::given(method("GET"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller"))
                .respond_with(move |_: &wiremock::Request| {
                    let runtime = if runtime_stopped.load(Ordering::SeqCst) {
                        stopped_runtime.clone()
                    } else {
                        json!({"status": "ok", "manager": {"state": "enabled"}})
                    };

                    ResponseTemplate::new(200).set_body_json(runtime)
                })
                .mount(&server)
                .await;

            let action_stopped = Arc::clone(&stopped);
            let action_start_attempts = Arc::clone(&start_attempts);

            Mock::given(method("POST"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller"))
                .respond_with(move |request: &wiremock::Request| {
                    let action: Value = request.body_json().expect("NVUE action payload");

                    if action.get("@stop").is_some() {
                        action_stopped.store(true, Ordering::SeqCst);

                        return ResponseTemplate::new(200).set_body_json(json!({}));
                    }

                    assert!(action.get("@start").is_some(), "expected start action");

                    if action_start_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                        return ResponseTemplate::new(400).set_body_string("start failed");
                    }

                    action_stopped.store(false, Ordering::SeqCst);

                    ResponseTemplate::new(200).set_body_json(json!({}))
                })
                .mount(&server)
                .await;

            let switch = SwitchGb200Nvidia::for_test(&server.uri());

            let error = switch
                .restart_cluster_app("nmx-controller")
                .await
                .expect_err("activation start fails after a successful stop");

            assert!(error.message.contains("@start"), "{}", error.message);
            assert!(stopped.load(Ordering::SeqCst));
            assert_eq!(start_attempts.load(Ordering::SeqCst), 1);

            let readiness = switch
                .wait_for_cluster_app_manager_action_ready("nmx-controller")
                .await
                .expect("a retry starts the stopped controller before manager actions");

            assert!(matches!(readiness, ClusterAppManagerReadiness::Ready(_, _)));
            assert!(!stopped.load(Ordering::SeqCst));
            assert_eq!(start_attempts.load(Ordering::SeqCst), 2);
        }
    }

    #[tokio::test]
    async fn managed_controller_stop_accepts_explicit_stopped_runtime_and_connection_down() {
        for (runtime, connection) in [
            (json!({"status": "stopped"}), json!("down")),
            (
                json!({"status": "notok", "reason": "stopped by user"}),
                json!({"state": "down"}),
            ),
            (
                json!({"addition-info": "CONTROL_PLANE_STATE_STOPPED"}),
                json!("down"),
            ),
        ] {
            let server = MockServer::start().await;

            mock_controller_runtime(&server, runtime, 1).await;
            mock_controller_connection(&server, connection, 1).await;

            SwitchGb200Nvidia::for_test(&server.uri())
                .wait_for_cluster_controller_stopped()
                .await
                .expect("explicit stopped runtime and disconnected controller prove shutdown");
        }
    }

    #[tokio::test]
    async fn managed_controller_stop_polls_transitional_runtime() {
        let server = MockServer::start().await;

        mock_controller_runtime(&server, json!({"status": "notok", "reason": "stopping"}), 1).await;
        mock_controller_runtime(&server, json!({"status": "stopped"}), 1).await;
        mock_controller_connection(&server, json!("down"), 1).await;

        SwitchGb200Nvidia::for_test(&server.uri())
            .wait_for_cluster_controller_stopped()
            .await
            .expect("transitional runtime must be polled until stopped");
    }

    #[tokio::test]
    async fn managed_controller_stop_distinguishes_absence_from_failed_reads() {
        for status in [404, 401, 503] {
            let server = MockServer::start().await;

            Mock::given(method("GET"))
                .and(path("/nvue_v1/cluster/apps/nmx-controller"))
                .respond_with(ResponseTemplate::new(status))
                .expect(1)
                .mount(&server)
                .await;

            let result = SwitchGb200Nvidia::for_test(&server.uri())
                .wait_for_cluster_controller_stopped()
                .await;

            assert_eq!(result.is_ok(), status == 404, "HTTP {status}");
        }
    }

    #[tokio::test]
    async fn managed_controller_stop_rejects_transport_failure() {
        let listener = std::net::TcpListener::bind(("127.0.0.1", 0))
            .expect("reserve a loopback port for the disconnected transport");

        let address = listener
            .local_addr()
            .expect("read reserved loopback address");

        let switch = SwitchGb200Nvidia::for_test(&format!("http://{address}"));

        drop(listener);

        switch
            .wait_for_cluster_controller_stopped()
            .await
            .expect_err("connection failure cannot prove controller absence");
    }

    #[tokio::test]
    async fn managed_controller_stop_times_out_on_unknown_or_contradictory_runtime() {
        for (runtime, connection_reads) in [
            (json!({}), 0),
            (json!({"status": "notok"}), 0),
            (json!({"status": "ok", "reason": "stopped by user"}), 0),
            (
                json!({"status": "stopped"}),
                u64::from(config::MAX_RETRY_ATTEMPTS) + 1,
            ),
        ] {
            let server = MockServer::start().await;

            mock_controller_runtime(&server, runtime, u64::from(config::MAX_RETRY_ATTEMPTS) + 1)
                .await;

            mock_controller_connection(&server, json!("up"), connection_reads).await;

            let error = SwitchGb200Nvidia::for_test(&server.uri())
                .wait_for_cluster_controller_stopped()
                .await
                .expect_err("unknown, contradictory, or connected runtime cannot prove shutdown");

            assert_eq!(error.code, ErrorCode::Timeout);
        }
    }

    #[tokio::test]
    async fn managed_controller_stop_requires_readable_down_connection() {
        for connection in [json!(null), json!({}), json!("n/a"), json!("unknown")] {
            let server = MockServer::start().await;
            let reads = u64::from(config::MAX_RETRY_ATTEMPTS) + 1;

            mock_controller_runtime(&server, json!({"status": "stopped"}), reads).await;
            mock_controller_connection(&server, connection, reads).await;

            let error = SwitchGb200Nvidia::for_test(&server.uri())
                .wait_for_cluster_controller_stopped()
                .await
                .expect_err("missing or unknown connection state cannot prove shutdown");

            assert_eq!(error.code, ErrorCode::Timeout);
        }

        let server = MockServer::start().await;

        mock_controller_runtime(&server, json!({"status": "stopped"}), 1).await;

        Mock::given(method("GET"))
            .and(path("/nvue_v1/cluster"))
            .respond_with(ResponseTemplate::new(503))
            .expect(1)
            .mount(&server)
            .await;

        SwitchGb200Nvidia::for_test(&server.uri())
            .wait_for_cluster_controller_stopped()
            .await
            .expect_err("failed connection read cannot prove shutdown");
    }

    #[test]
    fn nvue_http_status_from_message_extracts_status() {
        assert_eq!(
            nvue_http_status_from_message(
                "nvue post /manager/encryption @update failed: http post /manager/encryption returned 409"
            ),
            Some(409)
        );
        assert_eq!(
            nvue_http_status_from_message("returned 400: bad body"),
            Some(400)
        );
        assert_eq!(nvue_http_status_from_message("connection refused"), None);
        assert_eq!(nvue_http_status_from_message("returned soon"), None);
    }

    #[test]
    fn client_4xx_rejections_surface() {
        for status in [400u16, 405, 409, 422, 499] {
            let err = RmsError::internal(format!(
                "NVUE POST /x @update failed: HTTP POST /x returned {status}"
            ));
            assert!(
                is_nonretryable_encryption_bind_error(&err),
                "status {status} should surface"
            );
        }
    }

    #[test]
    fn typed_client_codes_surface() {
        for code in [
            ErrorCode::InvalidArgument,
            ErrorCode::NotFound,
            ErrorCode::AlreadyExists,
            ErrorCode::FailedPrecondition,
        ] {
            assert!(is_nonretryable_encryption_bind_error(&RmsError::new(
                code, "rejected"
            )));
        }
    }

    #[test]
    fn failed_action_job_surfaces() {
        let err = RmsError::internal("NVUE action enc-1 failed with state action_failed");
        assert!(is_nonretryable_encryption_bind_error(&err));
    }

    #[test]
    fn transient_and_transport_errors_keep_the_backstop() {
        // Auth-during-transition and request timeout HTTP statuses.
        for status in [401u16, 403, 408] {
            let err = RmsError::internal(format!(
                "NVUE POST /x @update failed: HTTP POST /x returned {status}"
            ));
            assert!(
                !is_nonretryable_encryption_bind_error(&err),
                "status {status} should keep the SSH backstop"
            );
        }

        // Server-side 5xx errors.
        for status in [500u16, 502, 503] {
            let err = RmsError::internal(format!(
                "NVUE POST /x @update failed: HTTP POST /x returned {status}"
            ));
            assert!(
                !is_nonretryable_encryption_bind_error(&err),
                "status {status} should keep the SSH backstop"
            );
        }

        // Connectivity / TLS transport failures (no HTTP status in the message).
        for message in [
            "NVUE POST /x @update failed: post /x: error trying to connect: connection refused",
            "NVUE POST /x @update failed: post /x: tls handshake eof",
        ] {
            assert!(!is_nonretryable_encryption_bind_error(&RmsError::internal(
                message
            )));
        }

        // Typed transport codes.
        for code in [
            ErrorCode::Timeout,
            ErrorCode::Unavailable,
            ErrorCode::ConnectionRefused,
            ErrorCode::DnsResolutionFailed,
            ErrorCode::Unauthenticated,
        ] {
            assert!(!is_nonretryable_encryption_bind_error(&RmsError::new(
                code,
                "transient"
            )));
        }
    }
}
