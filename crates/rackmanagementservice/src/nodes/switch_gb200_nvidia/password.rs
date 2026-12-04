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

//! Password rotation and post-boot password recovery workflows for NVIDIA GB200 switches.

use std::time::Duration;

use tokio::time::Instant;

use nvswitch_cli::{NvCommand, NvConfigOperation};

use super::system_image::NVOS_INSTALLATION_PROBE_COMMAND;
use super::validation::is_valid_system_username;
use super::{SwitchGb200Nvidia, config};
use crate::domain::rack::EndpointCredentials;
use crate::transport::http_client::HttpClient;
use crate::transport::ssh_client::{PasswordChangeOutcome, SshClient, SshEndpoint};
use crate::utilities::error::{ErrorCode, Result, RmsError};

use nvue_client::system::{SYSTEM_ENDPOINT, UserPasswordPatch, user_endpoint_for_revision};
use nvue_client::{ClientCredentials as NvueCredentials, SharedClient as SharedNvueClient};
use secrecy::{ExposeSecret, SecretString};

/// Grace period for the requested password to start working after the apply
/// wait ends or the switch reports the change as applied.
const RECOVERED_PASSWORD_VALIDATION_TIMEOUT: Duration = Duration::from_secs(60);
const RECOVERED_PASSWORD_VALIDATION_INTERVAL: Duration = Duration::from_secs(5);

/// Connection bound for each login probe, kept short so polling stays responsive.
const RECOVERED_PASSWORD_PROBE_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Password of the factory-default `admin` account.
const FACTORY_ADMIN_PASSWORD: &str = "admin";

/// Reject the factory-default password as a replacement.
///
/// The factory credential authenticates before the mandatory change, so a
/// probe would mistake it for an already-applied replacement.
pub(super) fn ensure_not_factory_password(new_password: &str) -> Result<()> {
    if new_password == FACTORY_ADMIN_PASSWORD {
        return Err(RmsError::invalid_argument(
            "new password must differ from the factory-default admin password",
        ));
    }

    Ok(())
}

/// Longest a login probe's command may run, and so the longest its session may
/// stay silent.
const RECOVERED_LOGIN_PROBE_COMMAND_TIMEOUT: Duration = SshClient::DEFAULT_TIMEOUT;

/// Harmless NVOS command proving a fresh session reached a usable shell.
///
/// Authenticating alone does not show that mandatory password enrollment has
/// finished, so the probe must also run a command.
const RECOVERED_LOGIN_PROBE_COMMAND: &str = "nv show system version";

/// Leading text of the error returned when the password is applied but the
/// configuration could not be persisted or the session is not yet usable.
///
/// Callers test a failure message with
/// [`is_password_applied_persistence_failure`] to report the partial outcome; a
/// retry then verifies and saves instead of changing the password again.
const PASSWORD_APPLIED_PERSISTENCE_FAILED: &str = "password applied; persistence failed";

/// Leading text of the error returned when RMS submitted the factory password
/// change but could not confirm whether it took effect.
///
/// The commit may still be running, so a caller that retries must not repeat
/// the factory login; it may only probe the requested password. Test a failure
/// message with [`is_factory_change_unconfirmed`].
const FACTORY_CHANGE_UNCONFIRMED: &str = "factory password change unconfirmed";

/// Whether an error message reports that the factory password change was
/// submitted but its outcome is unknown.
pub(crate) fn is_factory_change_unconfirmed(error_message: &str) -> bool {
    error_message.starts_with(FACTORY_CHANGE_UNCONFIRMED)
}

/// Job-result phase reported when the password changed but was not persisted.
#[allow(dead_code)]
pub(crate) const PASSWORD_APPLIED_PERSISTENCE_FAILED_PHASE: &str =
    "password_applied_persistence_failed";

/// Whether an error message reports that the password changed but was not
/// persisted.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn is_password_applied_persistence_failure(error_message: &str) -> bool {
    error_message.starts_with(PASSWORD_APPLIED_PERSISTENCE_FAILED)
}

fn password_applied_persistence_failure(code: ErrorCode, detail: &str) -> RmsError {
    RmsError::new(
        post_apply_error_code(code),
        format!("{PASSWORD_APPLIED_PERSISTENCE_FAILED}: {detail}"),
    )
}

/// The code to report for a failure after the password took effect.
///
/// `Unauthenticated` would read as "the credentials were rejected", which
/// callers treat as a failure before any change was made (and retry or
/// rewrite). After the password has taken effect it is a persistence problem,
/// so it is reported as `Internal`.
fn post_apply_error_code(code: ErrorCode) -> ErrorCode {
    if code == ErrorCode::Unauthenticated {
        ErrorCode::Internal
    } else {
        code
    }
}

/// Result of a resumable switch password rotation.
///
/// The RPC worker serializes this as a secret-free phase marker so callers can
/// distinguish a newly applied revision from a resumed partial success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SwitchSystemPasswordUpdateOutcome {
    /// Current credentials authenticated and RMS ran the normal update flow.
    ///
    /// `revision_id` is absent only when the requested password already
    /// authenticated and NVUE reported no configuration diff.
    Updated { revision_id: Option<String> },

    /// RMS resumed an interrupted credential transition and saved the running
    /// config.
    Resumed,

    /// RMS replaced the factory-default `admin` password through the mandatory
    /// SSH prompt and validated the requested password through SSH.
    RecoveredFactoryDefault,
}

impl SwitchSystemPasswordUpdateOutcome {
    pub(crate) fn phase(&self) -> &'static str {
        match self {
            Self::Updated { .. } => "password_update_persisted",
            Self::Resumed => "applied_config_persisted",
            Self::RecoveredFactoryDefault => "factory_default_admin_password_recovered",
        }
    }

    pub(crate) fn revision_id(&self) -> Option<&str> {
        match self {
            Self::Updated { revision_id } => revision_id.as_deref(),
            Self::Resumed | Self::RecoveredFactoryDefault => None,
        }
    }
}

// ── Password update helpers ─────────────────────────────────────────

fn redact_password_update_error(
    message: &str,
    new_password: &str,
    encoded_password: &str,
) -> String {
    // NVUE policy errors can echo the rejected password value. Scrub both the
    // caller's plaintext and the base64 wire value before reporting upstream.
    let mut redacted = message.to_owned();

    for secret in [new_password, encoded_password] {
        if !secret.is_empty() {
            redacted = redacted.replace(secret, "XXXX");
        }
    }

    common::redaction::redact_secret_fields(&redacted)
}

fn redact_password_update_rms_error(
    err: RmsError,
    new_password: &str,
    encoded_password: &str,
) -> RmsError {
    RmsError::new(
        err.code,
        redact_password_update_error(&err.message, new_password, encoded_password),
    )
}

impl SwitchGb200Nvidia {
    // ── Switch System user security operations ──────────────────────────────

    /// Update an NVOS user's password and persist it across reboots.
    ///
    /// Flow:
    /// 1. Verify current credentials and return when the active user already
    ///    has the requested password.
    /// 2. Create an NVUE revision.
    /// 3. Stage the password change on that revision.
    /// 4. Apply the revision.
    /// 5. For active-user rotation, poll with candidate credentials while
    ///    retaining old credentials for terminal diagnostics; temporary 401s
    ///    are retryable only in this candidate-credential handoff path.
    /// 6. Treat NVUE no-config-diff as apply success for idempotency.
    /// 7. Commit in-memory credentials after candidate credentials prove the
    ///    requested active-user password is usable.
    /// 8. Save the applied NVUE config, including after no-config-diff, so
    ///    retries can complete reboot persistence after an earlier save failure.
    pub async fn update_system_user_password_persisted(
        &mut self,
        user_id: &str,
        new_password: &str,
    ) -> Result<()> {
        self.update_system_user_password_persisted_with_result(user_id, new_password)
            .await
            .map(|_| ())
    }

    async fn update_system_user_password_persisted_with_result(
        &mut self,
        user_id: &str,
        new_password: &str,
    ) -> Result<Option<String>> {
        if user_id.is_empty() {
            return Err(RmsError::invalid_argument("username must not be empty"));
        }

        if new_password.is_empty() {
            return Err(RmsError::invalid_argument("password must not be empty"));
        }

        let (active_auth_username, requested_password_matches_active_credentials) = {
            let (current_username, current_password) = self.require_host_credentials()?;
            let matches_active_user = user_id == current_username;
            (
                matches_active_user.then(|| current_username.to_owned()),
                matches_active_user && current_password.expose_secret() == new_password,
            )
        };

        if requested_password_matches_active_credentials {
            // A no-op must still prove that the configured endpoint credentials
            // pass NVUE authentication. Some NVUE builds can return other
            // non-2xx statuses from `/system`; stale credentials are the 401
            // case we must reject before reporting success.
            self.verify_current_nvue_credentials().await?;

            tracing::info!(
                node = %self.id,
                user = %user_id,
                "switch password rotation skipped because requested password already authenticates"
            );

            return Ok(None);
        }

        let revision_id = self.create_revision().await?;

        tracing::info!(
            node = %self.id,
            user = %user_id,
            revision = %revision_id,
            "created NVUE revision for switch password rotation"
        );

        let encoded_password = self
            .patch_system_user_password(&revision_id, user_id, new_password)
            .await?;

        tracing::info!(
            node = %self.id,
            user = %user_id,
            revision = %revision_id,
            "staged switch password update in NVUE revision"
        );

        self.nvue_start_config_revision(&revision_id)
            .await
            .map_err(|e| redact_password_update_rms_error(e, new_password, &encoded_password))?;

        tracing::info!(
            node = %self.id,
            user = %user_id,
            revision = %revision_id,
            "started NVUE revision apply for switch password rotation"
        );

        // Active-user rotation has a short ambiguity window: a successful apply
        // may require the new password, but an invalid or failed apply may
        // still only be visible with the old password. Use a candidate client
        // for polling, and keep the main client on old credentials until the
        // revision is confirmed applied or NVUE reports an idempotent no-diff.
        let candidate_nvue = active_auth_username
            .as_deref()
            .map(|username| self.build_candidate_nvue_client(username, new_password))
            .transpose()?;

        let outcome = self
            .wait_for_revision_applied_or_no_config_diff(
                &revision_id,
                Duration::from_secs(config::REVISION_APPLY_TIMEOUT_SECONDS),
                candidate_nvue.as_ref(),
            )
            .await
            .map_err(|e| redact_password_update_rms_error(e, new_password, &encoded_password))?;

        if !outcome.needs_save() {
            // Rotation still saves below: the save doubles as the repair path
            // for an earlier attempt that applied but failed to save.
            tracing::info!(
                node = %self.id,
                user = %user_id,
                revision = %revision_id,
                ?outcome,
                "switch password revision needed no save from apply; continuing to save applied config"
            );
        }

        if active_auth_username.is_some() {
            // Candidate polling only completes after the requested password can
            // read the revision. Refresh before save because active-user save
            // must use the new credentials even when apply reports no diff.
            tracing::info!(
                node = %self.id,
                user = %user_id,
                revision = %revision_id,
                "refreshing RMS NVUE credentials after active-user password rotation"
            );

            self.refresh_http_credentials(new_password).await?;
        }

        self.save_applied_revision(&revision_id)
            .await
            .map_err(|e| redact_password_update_rms_error(e, new_password, &encoded_password))?;

        tracing::info!(
            node = %self.id,
            user = %user_id,
            revision = %revision_id,
            "saved applied switch password revision for reboot persistence"
        );

        Ok(Some(revision_id))
    }

    /// Update an NVOS user's password or resume an earlier active-user rotation
    /// that was applied but not saved.
    ///
    /// Endpoint credentials drive normal password updates. When the target and
    /// endpoint users match, the requested password can authenticate a resume
    /// attempt. After authentication succeeds, RMS saves the applied config and
    /// refreshes the endpoint credentials.
    ///
    /// `candidate_nvue` lets the RPC worker provide an initialized TLS client
    /// after endpoint authentication fails. When it is `None`, this method
    /// builds an equivalent client from the current NVUE configuration after
    /// the same failure. A supplied candidate is ignored when the target and
    /// endpoint users differ.
    pub(crate) async fn update_system_user_password_persisted_resumable(
        &mut self,
        user_id: &str,
        password: &str,
        candidate_nvue: Option<SharedNvueClient>,
    ) -> Result<SwitchSystemPasswordUpdateOutcome> {
        if user_id.is_empty() {
            return Err(RmsError::invalid_argument("username must not be empty"));
        }

        if password.is_empty() {
            return Err(RmsError::invalid_argument("password must not be empty"));
        }

        let (target_is_endpoint_user, requested_password_matches_endpoint) = {
            let (username, current_password) = self.require_host_credentials()?;

            (
                username == user_id,
                username == user_id && current_password.expose_secret() == password,
            )
        };

        if let Some(candidate_nvue) = candidate_nvue
            && target_is_endpoint_user
        {
            // Probe the supplied candidate before touching the original
            // client. In the mTLS resume flow, endpoint-credential rejection
            // can leave the original transport unable to make another request.
            return self
                .resume_system_user_password_with_candidate(user_id, password, &candidate_nvue)
                .await;
        }

        match self.verify_current_nvue_credentials().await {
            Ok(()) if !requested_password_matches_endpoint => {
                let revision_id = self
                    .update_system_user_password_persisted_with_result(user_id, password)
                    .await?;

                return Ok(SwitchSystemPasswordUpdateOutcome::Updated { revision_id });
            }
            Ok(()) => {
                // Requested credentials already work. Save below so a retry can
                // repair an earlier apply-succeeded but save-failed attempt.
            }
            Err(e) if e.code == ErrorCode::Unauthenticated && target_is_endpoint_user => {
                // A 401 for endpoint credentials can mean the prior attempt
                // already changed the active endpoint user's password before
                // RMS failed to save the applied NVUE config. Probe the requested
                // password only to confirm that resume state; this branch sends
                // no password patch or revision apply.
                let candidate_nvue = self.build_candidate_nvue_client(user_id, password)?;
                return self
                    .resume_system_user_password_with_candidate(user_id, password, &candidate_nvue)
                    .await;
            }
            Err(e) => return Err(e),
        }

        self.save_current_applied_config()
            .await
            .map_err(|e| redact_password_update_rms_error(e, password, ""))?;

        tracing::info!(
            node = %self.id,
            user = %user_id,
            "saved applied config after confirming requested switch credentials"
        );

        Ok(SwitchSystemPasswordUpdateOutcome::Resumed)
    }

    async fn resume_system_user_password_with_candidate(
        &mut self,
        user_id: &str,
        password: &str,
        candidate_nvue: &SharedNvueClient,
    ) -> Result<SwitchSystemPasswordUpdateOutcome> {
        let status = Self::probe_nvue_credentials(
            candidate_nvue,
            "requested switch credentials before resuming password rotation",
        )
        .await?;

        if !(200..300).contains(&status) {
            if status == 401 && user_id == "admin" && self.require_host_credentials()?.0 == "admin"
            {
                self.recover_admin_password_after_boot(password).await?;

                return Ok(SwitchSystemPasswordUpdateOutcome::RecoveredFactoryDefault);
            }

            let code = match status {
                401 => ErrorCode::Unauthenticated,
                408 => ErrorCode::Timeout,
                503 => ErrorCode::Unavailable,
                _ => {
                    tracing::warn!(
                        node = %self.id,
                        status,
                        "requested switch credential probe returned unexpected HTTP status"
                    );

                    ErrorCode::Internal
                }
            };

            let message = if status == 401 {
                format!(
                    "neither endpoint nor requested switch credentials authenticated for password rotation: HTTP GET {SYSTEM_ENDPOINT} returned 401"
                )
            } else {
                format!(
                    "failed to verify requested switch credentials before resuming password rotation: HTTP GET {SYSTEM_ENDPOINT} returned {status}"
                )
            };

            return Err(RmsError::new(code, message));
        }

        Self::save_current_applied_config_with_client(candidate_nvue)
            .await
            .map_err(|e| redact_password_update_rms_error(e, password, ""))?;

        self.refresh_http_credentials(password).await?;

        tracing::info!(
            node = %self.id,
            user = %user_id,
            "saved applied config after confirming requested switch credentials"
        );

        Ok(SwitchSystemPasswordUpdateOutcome::Resumed)
    }

    async fn verify_current_nvue_credentials(&self) -> Result<()> {
        let status = Self::probe_nvue_credentials(
            self.nvue_client()?,
            "current switch credentials before skipping password rotation",
        )
        .await?;

        if status == 401 {
            return Err(RmsError::unauthenticated(format!(
                "failed to verify current switch credentials before skipping password rotation: HTTP GET {SYSTEM_ENDPOINT} returned 401"
            )));
        }

        Ok(())
    }

    async fn probe_nvue_credentials(client: &SharedNvueClient, context: &str) -> Result<u16> {
        match client
            .probe(SYSTEM_ENDPOINT, HttpClient::DEFAULT_TIMEOUT)
            .await
        {
            Ok(status) => Ok(status),
            Err(e) => {
                let e = RmsError::from(e);

                Err(RmsError::new(
                    e.code,
                    format!("failed to verify {context}: {}", e.message),
                ))
            }
        }
    }

    async fn patch_system_user_password(
        &self,
        revision_id: &str,
        user_id: &str,
        new_password: &str,
    ) -> Result<String> {
        if !is_valid_system_username(user_id) {
            return Err(RmsError::invalid_argument(format!(
                "invalid user_id '{user_id}': only ASCII letters and digits are allowed"
            )));
        }

        let payload = UserPasswordPatch::new(new_password);
        let encoded_password = payload.password.clone();

        let payload = serde_json::to_value(&payload).map_err(|e| {
            RmsError::internal(format!("failed to serialize password update for NVUE: {e}"))
        })?;

        let endpoint = user_endpoint_for_revision(user_id, revision_id);

        self.nvue_http_patch_with_error_body(&endpoint, &payload, HttpClient::DEFAULT_TIMEOUT)
            .await
            .map_err(|e| {
                let message =
                    redact_password_update_error(&e.message, new_password, &encoded_password);

                RmsError::new(
                    e.code,
                    format!("failed to stage password update for user '{user_id}': {message}"),
                )
            })?;

        Ok(encoded_password)
    }

    /// Build an alternate-credential NVUE client for resumable rotation.
    pub(crate) fn build_candidate_nvue_client(
        &self,
        username: &str,
        password: &str,
    ) -> Result<SharedNvueClient> {
        Ok(self
            .nvue_client()?
            .clone_with_credentials(NvueCredentials::new(username, password)))
    }

    /// Selects credentials for physical admission without changing switch state.
    ///
    /// Rejected endpoint credentials permit a requested-password probe only for
    /// the same user. A returned alternate client is used for identity discovery
    /// and passed to the resumable update; persistence still follows admission.
    pub(crate) async fn authenticate_system_user_password_update(
        &self,
        user_id: &str,
        password: &str,
    ) -> Result<Option<SharedNvueClient>> {
        let Err(error) = self.verify_current_nvue_credentials().await else {
            return Ok(None);
        };

        if error.code != ErrorCode::Unauthenticated {
            return Err(error);
        }

        let (endpoint_username, _) = self.require_host_credentials()?;

        if endpoint_username != user_id {
            return Err(error);
        }

        let candidate = self.build_candidate_nvue_client(user_id, password)?;

        let status = Self::probe_nvue_credentials(
            &candidate,
            "requested switch credentials before mutation admission",
        )
        .await?;

        if status == 401 {
            return Err(RmsError::unauthenticated(
                "neither endpoint nor requested switch credentials authenticated for password rotation",
            ));
        }

        if !(200..300).contains(&status) {
            let code = match status {
                408 => ErrorCode::Timeout,
                503 => ErrorCode::Unavailable,
                _ => ErrorCode::Internal,
            };

            return Err(RmsError::new(
                code,
                format!(
                    "requested switch credential probe returned HTTP {status} before mutation admission"
                ),
            ));
        }

        Ok(Some(candidate))
    }

    async fn refresh_http_credentials(&mut self, new_password: &str) -> Result<()> {
        let username = self.require_host_credentials()?.0.to_owned();

        // Update the NVUE client first: if this fails, return before mutating
        // in-memory credentials so they never diverge from what the client uses.
        self.nvue_client()?
            .update_credentials(NvueCredentials::new(&username, new_password))
            .await?;

        let Some(EndpointCredentials::UserPass { password, .. }) = self
            .host_endpoint
            .as_mut()
            .and_then(|endpoint| endpoint.credentials.as_mut())
        else {
            return Err(RmsError::failed_precondition(
                "switch host credentials are required for NVUE/NVOS operations",
            ));
        };

        *password = SecretString::from(new_password);

        tracing::debug!(
            node = %self.id,
            user = %username,
            "refreshed in-memory NVUE credentials after password rotation"
        );

        Ok(())
    }

    /// Recover the `admin` password after a reboot or fresh install put the
    /// switch into the forced expired-password change flow.
    ///
    /// Flow:
    /// 1. Check the requested password first. When it already authenticates,
    ///    skip the change and resume at verification and saving, so a retry
    ///    after a partial success never changes the password again.
    /// 2. SSH in with the factory `admin`/`admin` credentials and drive the
    ///    mandatory prompts once. The session may stay silent for up to the
    ///    configured recovery window while NVOS commits the password. Once
    ///    NVOS confirms the apply, `nv config save` runs in that same session.
    /// 3. Verify independently: open a fresh session with the requested
    ///    password and run a harmless command. An unexpected disconnect, or an
    ///    expired window, is reconciled this way and never treated as proof of
    ///    success or failure. RMS does not interrupt the prompt, repeat the
    ///    factory login, or power cycle while a commit may still be pending.
    /// 4. Refresh this switch's credentials. Unless the password-change
    ///    session already saved the configuration, persist it through NVUE
    ///    when available and otherwise `nv config save` over a fresh SSH
    ///    session.
    ///
    /// When the password took effect but persistence is unconfirmed (the save
    /// failed, or the session never became usable), the error message starts
    /// with `password applied; persistence failed`. After NVOS confirms the
    /// save, a verification or credential-refresh failure has its own message
    /// ("password applied and configuration saved, but ...") without that
    /// prefix.
    ///
    /// Precondition: this Switch's host endpoint user must be `admin`.
    pub async fn recover_admin_password_after_boot(&mut self, new_password: &str) -> Result<()> {
        self.recover_admin_password_after_boot_with(new_password, AdminRecoveryOptions::default())
            .await
    }

    /// Recover the `admin` password like
    /// [`Self::recover_admin_password_after_boot`], with the caller's
    /// [`AdminRecoveryOptions`] bounding its time and selecting how it
    /// verifies and saves.
    pub(crate) async fn recover_admin_password_after_boot_with(
        &mut self,
        new_password: &str,
        options: AdminRecoveryOptions,
    ) -> Result<()> {
        let host_username = self.require_host_credentials()?.0.to_owned();

        if host_username != "admin" {
            return Err(RmsError::failed_precondition(
                "post-boot admin password recovery requires the switch user to be admin",
            ));
        }

        if new_password.is_empty() {
            return Err(RmsError::invalid_argument("new password must not be empty"));
        }

        ensure_not_factory_password(new_password)?;

        #[cfg(test)]
        if let Some(recover) = &self.ssh_password_recovery_for_test {
            recover("admin", new_password)?;
            self.refresh_http_credentials(new_password).await?;

            return Ok(());
        }

        self.require_host_endpoint()?;

        let plan = RecoveryPlan::new(self.password_recovery_timeout, options);

        tracing::info!(
            node = %self.id,
            apply_timeout_secs = plan.apply_timeout.as_secs(),
            budget_secs = options.budget.map(|budget| budget.as_secs()),
            "attempting expired admin recovery over SSH"
        );

        let outcome = recover_factory_admin_password(self, new_password, plan).await?;

        tracing::info!(node = %self.id, ?outcome, "admin password recovery completed");

        Ok(())
    }

    /// Persist the running configuration by running `nv config save` over a
    /// fresh SSH session authenticated with `password`.
    ///
    /// Used when NVUE cannot be reached, such as during factory-reset
    /// bootstrap before its TLS is ready.
    async fn save_config_over_ssh(&self, host: &str, password: &str) -> Result<()> {
        #[cfg(test)]
        if self.ssh_exec_for_test.is_some() {
            return self
                .nv_cli()
                .await?
                .run(NvCommand::config(NvConfigOperation::Save))
                .await
                .map(|_| ());
        }

        let client = SshClient::connect(
            SshEndpoint::new(host, "admin", password),
            SshClient::DEFAULT_TIMEOUT,
        )
        .await?;

        self.nv_cli_over(client)?
            .run(NvCommand::config(NvConfigOperation::Save))
            .await
            .map(|_| ())
    }
}

// ── Admin password recovery ─────────────────────────────────────────

/// How a login probe proves the requested password gives a usable session.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum LoginCheck {
    /// Run `nv show system version`. Needs `nvued`, so it also proves NVUE is
    /// serving.
    #[default]
    NvueVersion,

    /// Check that the `nv` binary exists. Needs only a working shell, for
    /// callers that must not depend on NVUE having started.
    BinaryPresent,
}

impl LoginCheck {
    fn command(self) -> &'static str {
        match self {
            Self::NvueVersion => RECOVERED_LOGIN_PROBE_COMMAND,
            Self::BinaryPresent => NVOS_INSTALLATION_PROBE_COMMAND,
        }
    }
}

/// When recovery saves the switch configuration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Persistence {
    /// Save as part of recovery.
    #[default]
    Save,

    /// Leave the save to the caller. Recovery still refreshes this node's
    /// credentials, so a caller with its own bounded save stage can retry the
    /// save there instead of failing recovery.
    Deferred,
}

/// How much of the configuration save recovery still has to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SavePlan {
    /// Save over NVUE, falling back to SSH.
    Perform,

    /// The password-change session already saved it.
    AlreadySaved,

    /// The caller saves it later.
    Deferred,
}

/// Caller-selected behavior of one admin password recovery.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AdminRecoveryOptions {
    /// Longest the whole recovery may take, or `None` for the configured
    /// apply and validation windows alone.
    ///
    /// Recovery never starts a factory change it cannot finish inside the
    /// budget, and bounds waiting on a pending commit by it. Cancellation is
    /// not observed mid-recovery because abandoning a pending commit is
    /// unsafe; callers observe it once recovery returns, at most one budget
    /// later.
    pub budget: Option<Duration>,

    /// How login probes verify the requested password.
    pub login_check: LoginCheck,

    /// When the configuration is saved.
    pub persistence: Persistence,
}

/// Time bounds and modes for one admin password recovery.
#[derive(Clone, Copy, Debug)]
struct RecoveryPlan {
    /// Longest to wait for NVOS to confirm the replacement password.
    apply_timeout: Duration,

    /// Grace period for the requested password to start working once the
    /// apply wait ends.
    validation_timeout: Duration,

    /// Delay between login probes.
    validation_interval: Duration,

    /// When the whole recovery must be over, if the caller bounded it.
    deadline: Option<Instant>,

    /// How login probes verify the requested password.
    login_check: LoginCheck,

    /// When the configuration is saved.
    persistence: Persistence,
}

impl RecoveryPlan {
    fn new(apply_timeout: Duration, options: AdminRecoveryOptions) -> Self {
        Self {
            apply_timeout,
            validation_timeout: RECOVERED_PASSWORD_VALIDATION_TIMEOUT,
            validation_interval: RECOVERED_PASSWORD_VALIDATION_INTERVAL,
            deadline: options.budget.map(|budget| Instant::now() + budget),
            login_check: options.login_check,
            persistence: options.persistence,
        }
    }

    /// `duration`, shortened to the time left before the deadline.
    fn within_budget(&self, duration: Duration) -> Duration {
        match self.deadline {
            Some(deadline) => duration.min(deadline.saturating_duration_since(Instant::now())),
            None => duration,
        }
    }

    fn budget_spent(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    /// The save still owed once the password-change session did, or did not,
    /// save the configuration.
    fn save_plan(&self, already_saved: bool) -> SavePlan {
        if already_saved {
            SavePlan::AlreadySaved
        } else if self.persistence == Persistence::Deferred {
            SavePlan::Deferred
        } else {
            SavePlan::Perform
        }
    }
}

/// Result of one fresh-session login attempt.
#[derive(Debug)]
enum LoginProbe {
    /// Authenticated and ran a harmless command.
    Usable,

    /// SSH rejected the credentials.
    Rejected,

    /// Authenticated, but the command session failed.
    Unusable(RmsError),
}

/// How the factory-credential password change ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FactoryPasswordChange {
    /// NVOS confirmed the apply.
    Applied,

    /// NVOS confirmed the apply and `nv config save` then succeeded in the
    /// same session.
    AppliedAndSaved,

    /// The session closed after submission without an apply confirmation.
    ///
    /// `apply_deadline` is when the apply window ends. The driver measures it
    /// from the moment it began waiting for the apply, after SSH setup, so
    /// connection time never shortens the window verification may use.
    Disconnected { apply_deadline: Instant },

    /// The apply window expired with no confirmation; the commit may still be
    /// running.
    ApplyWindowExpired,
}

/// How a recovery finished, for logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RecoveryOutcome {
    /// The requested password already worked; RMS only verified and saved.
    AlreadyApplied,

    /// RMS drove the mandatory prompt, then verified and saved.
    Changed,
}

/// Switch-side operations recovery needs, separated so the sequencing is
/// testable without SSH.
trait AdminPasswordRecoveryDriver {
    /// Open a fresh session with `password` and run a harmless command.
    ///
    /// Connection failures other than a credential rejection are errors.
    async fn probe_login(&self, password: &str, check: LoginCheck) -> Result<LoginProbe>;

    /// Log in with the factory credentials and drive the mandatory prompts.
    ///
    /// Connection and prompt failures are errors; an expired apply window is
    /// [`FactoryPasswordChange::ApplyWindowExpired`]. `apply_timeout` bounds
    /// the apply wait, not SSH setup.
    ///
    /// With [`Persistence::Save`] the driver also saves the configuration in
    /// the password-change session once NVOS confirms the apply
    /// ([`FactoryPasswordChange::AppliedAndSaved`]). With
    /// [`Persistence::Deferred`] it never saves, so the caller controls when
    /// the new password becomes the startup configuration.
    async fn change_factory_password(
        &self,
        new_password: &str,
        apply_timeout: Duration,
        persistence: Persistence,
    ) -> Result<FactoryPasswordChange>;

    /// Refresh in-memory credentials and persist the configuration.
    ///
    /// `save` says whether the configuration still needs saving. A failure
    /// reports whether NVOS confirmed a save before it happened.
    async fn persist_recovered_password(
        &mut self,
        new_password: &str,
        save: SavePlan,
    ) -> std::result::Result<(), PersistFailure>;
}

/// A failed [`AdminPasswordRecoveryDriver::persist_recovered_password`].
#[derive(Debug)]
struct PersistFailure {
    error: RmsError,

    /// NVOS confirmed the configuration save before the failure, so only the
    /// RMS credential refresh remains to repair.
    config_saved: bool,
}

impl PersistFailure {
    fn unsaved(error: RmsError) -> Self {
        Self {
            error,
            config_saved: false,
        }
    }

    fn saved(error: RmsError) -> Self {
        Self {
            error,
            config_saved: true,
        }
    }
}

/// The last thing a login poll saw, used to explain a failed verification.
#[derive(Debug)]
enum LoginObservation {
    Rejected,
    Unusable(String),
    Unreachable(RmsError),
}

impl LoginObservation {
    fn describe(&self) -> String {
        match self {
            Self::Rejected => "SSH credentials rejected".to_owned(),
            Self::Unusable(message) => message.clone(),
            Self::Unreachable(error) => error.message.clone(),
        }
    }
}

/// What a login poll reports when the window ends before any attempt finished.
fn window_expired_observation() -> LoginObservation {
    LoginObservation::Unreachable(RmsError::new(
        ErrorCode::Timeout,
        "login probe did not finish within the validation window",
    ))
}

/// Poll until the requested password gives a usable command session or
/// `timeout` passes, returning what the last attempt saw.
///
/// Each probe and each pause is bounded by the time left in the window, so the
/// call never outlives `timeout`. A probe that does not finish in time is
/// abandoned, and a `Usable` result only counts when it arrives inside the
/// window.
async fn wait_for_usable_login<D: AdminPasswordRecoveryDriver>(
    driver: &D,
    password: &str,
    check: LoginCheck,
    timeout: Duration,
    interval: Duration,
) -> std::result::Result<(), LoginObservation> {
    let deadline = Instant::now() + timeout;
    let mut last = None;

    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());

        // Never start a probe once the window is spent. A timeout polls its
        // future first, so a zero-length one could still accept a ready probe.
        if remaining.is_zero() {
            return Err(last.unwrap_or_else(window_expired_observation));
        }

        let probe = tokio::time::timeout(remaining, driver.probe_login(password, check))
            .await
            .ok();

        let observation = match probe {
            // Likewise a probe that finished only after the deadline does not
            // count, even if the timeout had not yet noticed.
            Some(Ok(LoginProbe::Usable)) if Instant::now() <= deadline => return Ok(()),
            Some(Ok(LoginProbe::Usable)) => {
                tracing::info!("restored SSH login became usable after the window ended");

                return Err(last.unwrap_or_else(window_expired_observation));
            }
            Some(Ok(LoginProbe::Rejected)) => LoginObservation::Rejected,
            Some(Ok(LoginProbe::Unusable(error))) => LoginObservation::Unusable(error.message),
            Some(Err(error)) => LoginObservation::Unreachable(error),
            None => {
                tracing::info!("restored SSH validation attempt did not finish in the window");

                return Err(last.unwrap_or_else(window_expired_observation));
            }
        };

        tracing::info!(
            observation = ?observation,
            "restored SSH validation attempt failed"
        );

        let remaining = deadline.saturating_duration_since(Instant::now());

        if remaining.is_zero() {
            return Err(observation);
        }

        last = Some(observation);

        tokio::time::sleep(interval.min(remaining)).await;
    }
}

/// Recover the admin password through `driver`, never changing a password that
/// already works.
///
/// The requested password is probed first, so a retry after a partial success
/// resumes instead of repeating the factory change:
///
/// - **Usable:** the change already happened; only persistence remains.
/// - **Authenticates but the command session is not usable:** wait up to
///   `window.validation_timeout` for the shell to become ready, then persist.
///   A session that never becomes usable is reported as "password applied;
///   persistence failed", because the password did take effect.
/// - **Rejected:** drive the factory prompt through
///   [`change_factory_password_and_persist`].
///
/// This is the testable core of
/// [`SwitchGb200Nvidia::recover_admin_password_after_boot`].
///
/// # Errors
///
/// Returns the driver's error when the initial probe cannot connect, the
/// factory change or verification fails, or persistence fails after the
/// password was applied.
async fn recover_factory_admin_password<D: AdminPasswordRecoveryDriver>(
    driver: &mut D,
    new_password: &str,
    plan: RecoveryPlan,
) -> Result<RecoveryOutcome> {
    let started = Instant::now();

    // Check the requested password before touching the factory prompt. A
    // retry after a partial success must verify and save, not change the
    // password again.
    match driver.probe_login(new_password, plan.login_check).await? {
        LoginProbe::Usable => {
            tracing::info!(
                "requested password already authenticates; resuming verification and save"
            );
        }
        LoginProbe::Unusable(error) => {
            // The requested password is accepted but the shell is not ready,
            // for example while enrollment is still finishing. Wait for it
            // rather than starting another change.
            tracing::info!(
                error = %error.message,
                "requested password authenticates but the command session is not usable yet"
            );

            wait_for_usable_login(
                driver,
                new_password,
                plan.login_check,
                plan.within_budget(plan.validation_timeout),
                plan.validation_interval,
            )
            .await
            .map_err(|last| {
                password_applied_persistence_failure(
                    ErrorCode::Internal,
                    &format!(
                        "command session is not usable with the requested password: {}",
                        last.describe()
                    ),
                )
            })?;
        }
        LoginProbe::Rejected => {
            return change_factory_password_and_persist(driver, new_password, plan, started).await;
        }
    }

    persist(driver, new_password, plan.save_plan(false)).await?;

    Ok(RecoveryOutcome::AlreadyApplied)
}

/// Change the factory password, verify it with a fresh login, then persist it.
///
/// Runs only after the requested password was rejected. The factory prompt is
/// driven exactly once; a lost or expired session is reconciled by probing the
/// requested password, never by a second factory attempt. How long that
/// verification may take depends on how sure the outcome is:
///
/// - **Applied, saved, or apply window expired:** `window.validation_timeout`.
/// - **Disconnected:** the commit may still be running, so poll until the
///   apply deadline the driver reported, which excludes SSH setup time, and
///   never for less than `window.validation_timeout`.
///
/// A configuration save made in the password-change session is reused instead
/// of repeated. `started` is the start of the whole recovery, used only for the
/// elapsed-time log.
///
/// # Errors
///
/// Returns the driver's error if the factory change fails, a
/// [`verification_failure`] if the requested password never becomes usable, or
/// a "password applied; persistence failed" error if persistence fails.
async fn change_factory_password_and_persist<D: AdminPasswordRecoveryDriver>(
    driver: &mut D,
    new_password: &str,
    plan: RecoveryPlan,
    started: Instant,
) -> Result<RecoveryOutcome> {
    // The factory prompt is a write. Never start one the budget cannot
    // cover, and never let the apply wait outlive it.
    if plan.budget_spent() {
        return Err(RmsError::timeout(
            "the recovery budget was spent before the factory password change started; \
             no change was made",
        ));
    }

    let change = driver
        .change_factory_password(
            new_password,
            plan.within_budget(plan.apply_timeout),
            plan.persistence,
        )
        .await?;

    tracing::info!(
        ?change,
        elapsed_ms = started.elapsed().as_millis(),
        "completed SSH password change; validating restored login"
    );

    // How long the requested password may take to start working depends on
    // how sure we are that the commit is over.
    let validation_window = plan.within_budget(match change {
        FactoryPasswordChange::Applied
        | FactoryPasswordChange::AppliedAndSaved
        | FactoryPasswordChange::ApplyWindowExpired => plan.validation_timeout,
        // The commit may still be running; keep polling for the rest of the
        // apply window without touching the factory credentials again.
        FactoryPasswordChange::Disconnected { apply_deadline } => apply_deadline
            .saturating_duration_since(Instant::now())
            .max(plan.validation_timeout),
    });

    if let Err(last) = wait_for_usable_login(
        driver,
        new_password,
        plan.login_check,
        validation_window,
        plan.validation_interval,
    )
    .await
    {
        return Err(verification_failure(change, plan, &last));
    }

    persist(
        driver,
        new_password,
        plan.save_plan(change == FactoryPasswordChange::AppliedAndSaved),
    )
    .await?;

    Ok(RecoveryOutcome::Changed)
}

fn factory_change_unconfirmed(code: ErrorCode, detail: &str) -> RmsError {
    RmsError::new(code, format!("{FACTORY_CHANGE_UNCONFIRMED}: {detail}"))
}

/// Whether NVOS confirmed the factory password change took effect.
fn change_outcome_is_confirmed(change: FactoryPasswordChange) -> bool {
    matches!(
        change,
        FactoryPasswordChange::Applied | FactoryPasswordChange::AppliedAndSaved
    )
}

/// Explain why the requested password never gave a usable session after a
/// factory password change.
///
/// - **Last attempt authenticated but had no usable command session:** the
///   password took effect. Unless the password-change session already saved
///   the configuration, this is a "password applied; persistence failed"
///   error. After a confirmed save it is reported as a verification failure
///   instead, so the error never claims a save that NVOS confirmed failed.
/// - **Last attempt could not reach the switch:** RMS could not verify the
///   password. The error keeps the attempt's code and connection detail and
///   never says the password was rejected.
/// - **Otherwise** the credentials were rejected, and the error depends on how
///   the change ended: an expired apply window is a `Timeout` that notes RMS
///   left the pending commit alone, and the other outcomes are `Internal`.
///
/// When NVOS never confirmed the change, the error starts with
/// `factory password change unconfirmed` (see [`is_factory_change_unconfirmed`])
/// so callers do not repeat the factory login.
fn verification_failure(
    change: FactoryPasswordChange,
    plan: RecoveryPlan,
    last: &LoginObservation,
) -> RmsError {
    if let LoginObservation::Unusable(message) = last {
        // The requested password authenticated, so the change took effect.
        let detail =
            format!("command session is not usable with the requested password: {message}");

        return if change == FactoryPasswordChange::AppliedAndSaved {
            RmsError::internal(format!(
                "password applied and configuration saved, but verification failed: {detail}"
            ))
        } else {
            password_applied_persistence_failure(ErrorCode::Internal, &detail)
        };
    }

    if let LoginObservation::Unreachable(error) = last {
        let how_it_ended = match change {
            FactoryPasswordChange::Applied | FactoryPasswordChange::AppliedAndSaved => {
                "NVOS confirmed the password change".to_owned()
            }
            FactoryPasswordChange::Disconnected { .. } => {
                "the SSH session closed before NVOS confirmed the password change".to_owned()
            }
            FactoryPasswordChange::ApplyWindowExpired => format!(
                "NVOS did not confirm the password change within {} seconds",
                plan.apply_timeout.as_secs()
            ),
        };

        let message = format!(
            "could not verify the requested password because the switch could not be \
             reached afterwards; {how_it_ended}: {}",
            error.message
        );

        return if change_outcome_is_confirmed(change) {
            RmsError::new(error.code, message)
        } else {
            factory_change_unconfirmed(error.code, &message)
        };
    }

    let detail = last.describe();

    match change {
        FactoryPasswordChange::ApplyWindowExpired => factory_change_unconfirmed(
            ErrorCode::Timeout,
            &format!(
                "NVOS did not confirm the password change within {} seconds and the requested \
                 password is not accepted yet; RMS left the pending commit alone and did not \
                 interrupt the prompt, repeat the factory login, or power cycle: {detail}",
                plan.apply_timeout.as_secs()
            ),
        ),
        FactoryPasswordChange::Disconnected { .. } => factory_change_unconfirmed(
            ErrorCode::Internal,
            &format!(
                "SSH session closed before NVOS confirmed the password change and the \
                 requested password was not accepted afterwards: {detail}"
            ),
        ),
        FactoryPasswordChange::Applied | FactoryPasswordChange::AppliedAndSaved => {
            RmsError::internal(format!(
                "SSH password recovery completed but restored SSH login validation failed: {detail}"
            ))
        }
    }
}

/// Persist the recovered password, reporting a failure as a partial outcome.
///
/// When the driver reports the configuration as saved, only the credential
/// refresh failed. That failure keeps its own description and is not reported
/// as a failed configuration save.
async fn persist<D: AdminPasswordRecoveryDriver>(
    driver: &mut D,
    new_password: &str,
    save: SavePlan,
) -> Result<()> {
    driver
        .persist_recovered_password(new_password, save)
        .await
        .map_err(|failure| {
            let PersistFailure {
                error,
                config_saved,
            } = failure;

            if config_saved {
                RmsError::new(
                    post_apply_error_code(error.code),
                    format!(
                        "password applied and configuration saved, but refreshing credentials \
                         failed: {}",
                        error.message
                    ),
                )
            } else {
                password_applied_persistence_failure(error.code, &error.message)
            }
        })
}

/// The switch performs its own recovery over SSH and NVUE.
impl AdminPasswordRecoveryDriver for SwitchGb200Nvidia {
    async fn probe_login(&self, password: &str, check: LoginCheck) -> Result<LoginProbe> {
        let host = self.require_host_endpoint()?.ip_address.clone();

        // The connect bound stays short so polling is responsive, but the idle
        // limit must cover the command timeout or a quiet command session is
        // dropped before the probe can finish.
        let client = match SshClient::connect_with_inactivity_timeout(
            SshEndpoint::new(&host, "admin", password),
            RECOVERED_PASSWORD_PROBE_CONNECT_TIMEOUT,
            Some(RECOVERED_LOGIN_PROBE_COMMAND_TIMEOUT),
        )
        .await
        {
            Ok(client) => client,
            Err(error) if error.code == ErrorCode::Unauthenticated => {
                return Ok(LoginProbe::Rejected);
            }
            Err(error) => return Err(error),
        };

        let result = client
            .exec(check.command(), RECOVERED_LOGIN_PROBE_COMMAND_TIMEOUT)
            .await;

        // The probe result is authoritative; dropping the client releases the
        // session if the explicit disconnect fails.
        let _ = client.close().await;

        Ok(match result {
            Ok(_) => LoginProbe::Usable,
            Err(error) => LoginProbe::Unusable(error),
        })
    }

    async fn change_factory_password(
        &self,
        new_password: &str,
        apply_timeout: Duration,
        persistence: Persistence,
    ) -> Result<FactoryPasswordChange> {
        let host = self.require_host_endpoint()?.ip_address.clone();

        let recovery = SshClient::connect_for_password_recovery(
            SshEndpoint::new(&host, "admin", FACTORY_ADMIN_PASSWORD),
            SshClient::DEFAULT_TIMEOUT,
            apply_timeout,
        )
        .await?;

        tracing::info!(node = %self.id, "connected with default admin credentials");

        // The apply window starts once connected, so SSH setup never shortens
        // what verification may use after a disconnect.
        let apply_deadline = Instant::now() + apply_timeout;

        // Save in the same session that set the password, unless the caller
        // defers it. A save that does not report success is not an error here;
        // persistence retries it over NVUE or a fresh SSH session.
        let outcome = match persistence {
            Persistence::Save => {
                recovery
                    .complete_expired_password_change_and_save(
                        new_password,
                        apply_timeout,
                        SshClient::DEFAULT_TIMEOUT,
                    )
                    .await
            }
            Persistence::Deferred => {
                recovery
                    .complete_expired_password_change(new_password, apply_timeout)
                    .await
            }
        };

        match outcome {
            Ok(PasswordChangeOutcome::Applied) => Ok(FactoryPasswordChange::Applied),
            Ok(PasswordChangeOutcome::AppliedAndSaved) => {
                Ok(FactoryPasswordChange::AppliedAndSaved)
            }
            Ok(PasswordChangeOutcome::DisconnectedAfterSubmission) => {
                Ok(FactoryPasswordChange::Disconnected { apply_deadline })
            }
            Err(error) if error.code == ErrorCode::Timeout => {
                Ok(FactoryPasswordChange::ApplyWindowExpired)
            }
            Err(error) => Err(error),
        }
    }

    async fn persist_recovered_password(
        &mut self,
        new_password: &str,
        save: SavePlan,
    ) -> std::result::Result<(), PersistFailure> {
        match save {
            SavePlan::AlreadySaved => {
                tracing::info!(
                    node = %self.id,
                    "configuration already saved in the password-change session"
                );

                return self
                    .refresh_http_credentials(new_password)
                    .await
                    .map_err(PersistFailure::saved);
            }
            SavePlan::Deferred => {
                tracing::info!(
                    node = %self.id,
                    "leaving the configuration save to the caller"
                );

                return self
                    .refresh_http_credentials(new_password)
                    .await
                    .map_err(PersistFailure::unsaved);
            }
            SavePlan::Perform => {}
        }

        // Refresh first: later NVUE calls must use the new password. Save over
        // SSH when NVUE cannot be used, then surface a refresh failure.
        let refreshed = self.refresh_http_credentials(new_password).await;

        let nvue_save = match &refreshed {
            Ok(()) => Some(self.save_current_applied_config().await),
            Err(_) => None,
        };

        match nvue_save {
            Some(Ok(())) => {
                tracing::info!(node = %self.id, "saved configuration through NVUE");
            }
            fallback => {
                let host = self
                    .require_host_endpoint()
                    .map_err(PersistFailure::unsaved)?
                    .ip_address
                    .clone();

                if let Some(Err(error)) = &fallback {
                    tracing::info!(
                        node = %self.id,
                        error = %error.message,
                        "NVUE save unavailable; saving over SSH"
                    );
                }

                self.save_config_over_ssh(&host, new_password)
                    .await
                    .map_err(|error| {
                        PersistFailure::unsaved(RmsError::new(
                            error.code,
                            format!("nv config save over SSH failed: {}", error.message),
                        ))
                    })?;

                tracing::info!(node = %self.id, "saved configuration over SSH");
            }
        }

        // The save is confirmed by here, so a refresh failure is not a failed
        // save.
        refreshed.map_err(PersistFailure::saved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use wiremock::matchers::{basic_auth, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    // ── Admin password recovery sequencing ──────────────────────────

    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    /// Scripted [`AdminPasswordRecoveryDriver`] that records every operation.
    struct FakeDriver {
        probes: Mutex<VecDeque<Result<LoginProbe>>>,
        change: Mutex<Option<Result<FactoryPasswordChange>>>,
        persist: Mutex<Option<Result<()>>>,
        events: Arc<Mutex<Vec<String>>>,
        checks: Mutex<Vec<LoginCheck>>,
        persistences: Mutex<Vec<Persistence>>,
    }

    impl FakeDriver {
        fn new(probes: Vec<Result<LoginProbe>>) -> Self {
            Self {
                probes: Mutex::new(probes.into()),
                change: Mutex::new(None),
                persist: Mutex::new(None),
                events: Arc::default(),
                checks: Mutex::default(),
                persistences: Mutex::default(),
            }
        }

        fn changing(self, change: Result<FactoryPasswordChange>) -> Self {
            *self.change.lock().unwrap() = Some(change);
            self
        }

        fn persisting(self, persist: Result<()>) -> Self {
            *self.persist.lock().unwrap() = Some(persist);
            self
        }

        fn events(&self) -> Vec<String> {
            self.events.lock().unwrap().clone()
        }

        fn persistences(&self) -> Vec<Persistence> {
            self.persistences.lock().unwrap().clone()
        }

        fn checks(&self) -> Vec<LoginCheck> {
            self.checks.lock().unwrap().clone()
        }

        fn record(&self, event: impl Into<String>) {
            self.events.lock().unwrap().push(event.into());
        }
    }

    impl AdminPasswordRecoveryDriver for FakeDriver {
        async fn probe_login(&self, password: &str, check: LoginCheck) -> Result<LoginProbe> {
            self.record(format!("probe:{password}"));
            self.checks.lock().unwrap().push(check);

            // An exhausted script keeps reporting the last-seen state: the
            // requested password is not accepted.
            self.probes
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(LoginProbe::Rejected))
        }

        async fn change_factory_password(
            &self,
            new_password: &str,
            apply_timeout: Duration,
            persistence: Persistence,
        ) -> Result<FactoryPasswordChange> {
            self.record(format!(
                "change:{new_password}:{}ms",
                apply_timeout.as_millis()
            ));
            self.persistences.lock().unwrap().push(persistence);

            self.change
                .lock()
                .unwrap()
                .take()
                .expect("test did not expect a factory password change")
        }

        async fn persist_recovered_password(
            &mut self,
            new_password: &str,
            save: SavePlan,
        ) -> std::result::Result<(), PersistFailure> {
            let config_saved = save == SavePlan::AlreadySaved;

            self.record(match save {
                SavePlan::AlreadySaved => format!("persist:{new_password}:already-saved"),
                SavePlan::Deferred => format!("persist:{new_password}:deferred"),
                SavePlan::Perform => format!("persist:{new_password}"),
            });

            self.persist
                .lock()
                .unwrap()
                .take()
                .unwrap_or(Ok(()))
                .map_err(|error| PersistFailure {
                    error,
                    config_saved,
                })
        }
    }

    fn fast_plan() -> RecoveryPlan {
        RecoveryPlan {
            apply_timeout: Duration::from_millis(120),
            validation_timeout: Duration::from_millis(40),
            validation_interval: Duration::from_millis(5),
            deadline: None,
            login_check: LoginCheck::NvueVersion,
            persistence: Persistence::Save,
        }
    }

    fn usable() -> Result<LoginProbe> {
        Ok(LoginProbe::Usable)
    }

    fn rejected() -> Result<LoginProbe> {
        Ok(LoginProbe::Rejected)
    }

    #[tokio::test]
    async fn waiting_for_a_login_returns_as_soon_as_the_password_is_usable() {
        let driver = FakeDriver::new(vec![rejected(), usable()]);

        wait_for_usable_login(
            &driver,
            "new-pw",
            LoginCheck::NvueVersion,
            Duration::from_secs(1),
            Duration::from_millis(5),
        )
        .await
        .unwrap();

        assert_eq!(driver.events(), ["probe:new-pw", "probe:new-pw"]);
    }

    #[tokio::test]
    async fn waiting_for_a_login_reports_what_the_last_attempt_saw() {
        let mut probes = Vec::new();
        probes.extend(
            (0..100).map(|_| Ok(LoginProbe::Unusable(RmsError::internal("nv: not ready")))),
        );

        let driver = FakeDriver::new(probes);

        let last = wait_for_usable_login(
            &driver,
            "new-pw",
            LoginCheck::NvueVersion,
            Duration::from_millis(30),
            Duration::from_millis(5),
        )
        .await
        .unwrap_err();

        assert!(matches!(&last, LoginObservation::Unusable(message) if message == "nv: not ready"));
        assert_eq!(last.describe(), "nv: not ready");
        assert_eq!(
            LoginObservation::Rejected.describe(),
            "SSH credentials rejected"
        );
    }

    /// Driver whose probe never finishes unless `finish_after` elapses.
    struct SlowProbeDriver {
        finish_after: Duration,
        first: Mutex<Option<LoginProbe>>,
    }

    impl AdminPasswordRecoveryDriver for SlowProbeDriver {
        async fn probe_login(&self, _password: &str, _check: LoginCheck) -> Result<LoginProbe> {
            if let Some(first) = self.first.lock().unwrap().take() {
                return Ok(first);
            }

            tokio::time::sleep(self.finish_after).await;

            Ok(LoginProbe::Usable)
        }

        async fn change_factory_password(
            &self,
            _new_password: &str,
            _apply_timeout: Duration,
            _persistence: Persistence,
        ) -> Result<FactoryPasswordChange> {
            unreachable!("not used by the login poll")
        }

        async fn persist_recovered_password(
            &mut self,
            _new_password: &str,
            _save: SavePlan,
        ) -> std::result::Result<(), PersistFailure> {
            unreachable!("not used by the login poll")
        }
    }

    #[tokio::test]
    async fn waiting_for_a_login_abandons_a_probe_that_outlives_the_window() {
        let driver = SlowProbeDriver {
            finish_after: Duration::from_secs(30),
            first: Mutex::new(Some(LoginProbe::Rejected)),
        };

        let started = Instant::now();

        let last = wait_for_usable_login(
            &driver,
            "new-pw",
            LoginCheck::NvueVersion,
            Duration::from_millis(100),
            Duration::from_millis(5),
        )
        .await
        .unwrap_err();

        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(matches!(last, LoginObservation::Rejected));
    }

    #[tokio::test]
    async fn waiting_for_a_login_does_not_sleep_past_the_window() {
        let driver = FakeDriver::new(vec![rejected()]);

        let started = Instant::now();

        let last = wait_for_usable_login(
            &driver,
            "new-pw",
            LoginCheck::NvueVersion,
            Duration::from_millis(50),
            Duration::from_secs(30),
        )
        .await
        .unwrap_err();

        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(matches!(last, LoginObservation::Rejected));
    }

    #[tokio::test]
    async fn recovery_resumes_without_changing_a_password_that_already_works() {
        let mut driver = FakeDriver::new(vec![usable()]);

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::AlreadyApplied);
        assert_eq!(driver.events(), ["probe:new-pw", "persist:new-pw"]);
    }

    #[tokio::test]
    async fn recovery_verifies_an_applied_change_with_a_fresh_login_before_saving() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied));

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::Changed);
        assert_eq!(
            driver.events(),
            [
                "probe:new-pw",
                "change:new-pw:120ms",
                "probe:new-pw",
                "persist:new-pw"
            ]
        );
    }

    #[tokio::test]
    async fn recovery_reuses_the_save_made_in_the_password_change_session() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::AppliedAndSaved));

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::Changed);

        // The fresh login still verifies the password; persistence then only
        // refreshes credentials instead of saving a second time.
        assert_eq!(
            driver.events(),
            [
                "probe:new-pw",
                "change:new-pw:120ms",
                "probe:new-pw",
                "persist:new-pw:already-saved"
            ]
        );
    }

    #[tokio::test]
    async fn recovery_does_not_trust_a_saved_session_the_device_contradicts() {
        let mut driver =
            FakeDriver::new(vec![rejected()]).changing(Ok(FactoryPasswordChange::AppliedAndSaved));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert!(
            error
                .message
                .contains("restored SSH login validation failed"),
            "{}",
            error.message
        );
        assert!(!driver.events().iter().any(|e| e.starts_with("persist")));
    }

    #[tokio::test]
    async fn recovery_does_not_trust_an_apply_confirmation_the_device_contradicts() {
        let mut driver =
            FakeDriver::new(vec![rejected()]).changing(Ok(FactoryPasswordChange::Applied));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Internal);
        assert!(
            error
                .message
                .contains("restored SSH login validation failed"),
            "{}",
            error.message
        );
        assert!(!driver.events().iter().any(|e| e.starts_with("persist")));
    }

    /// Driver on tokio's clock whose requested password starts working a fixed
    /// time after the apply wait begins, which is after SSH setup.
    struct TimedDriver {
        /// How long SSH setup takes before the apply wait begins.
        ssh_setup: Duration,

        /// Delay from the start of the apply wait until login works.
        usable_after_apply_started: Duration,

        apply_started: Mutex<Option<Instant>>,
        changes: Mutex<u32>,
    }

    impl TimedDriver {
        fn new(ssh_setup: Duration, usable_after_apply_started: Duration) -> Self {
            Self {
                ssh_setup,
                usable_after_apply_started,
                apply_started: Mutex::new(None),
                changes: Mutex::new(0),
            }
        }
    }

    impl AdminPasswordRecoveryDriver for TimedDriver {
        async fn probe_login(&self, _password: &str, _check: LoginCheck) -> Result<LoginProbe> {
            let usable = self
                .apply_started
                .lock()
                .unwrap()
                .is_some_and(|at| at.elapsed() >= self.usable_after_apply_started);

            Ok(if usable {
                LoginProbe::Usable
            } else {
                LoginProbe::Rejected
            })
        }

        async fn change_factory_password(
            &self,
            _new_password: &str,
            apply_timeout: Duration,
            _persistence: Persistence,
        ) -> Result<FactoryPasswordChange> {
            *self.changes.lock().unwrap() += 1;

            // SSH setup does not count against the apply window.
            tokio::time::sleep(self.ssh_setup).await;

            let apply_started = Instant::now();
            *self.apply_started.lock().unwrap() = Some(apply_started);

            Ok(FactoryPasswordChange::Disconnected {
                apply_deadline: apply_started + apply_timeout,
            })
        }

        async fn persist_recovered_password(
            &mut self,
            _new_password: &str,
            _save: SavePlan,
        ) -> std::result::Result<(), PersistFailure> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn recovery_keeps_verifying_after_a_disconnect_without_repeating_the_change() {
        // The password starts working 60 ms after the apply wait begins: after
        // the 40 ms validation minimum, inside the 120 ms apply window.
        let mut driver = TimedDriver::new(Duration::ZERO, Duration::from_millis(60));

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::Changed);
        assert_eq!(*driver.changes.lock().unwrap(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn ssh_setup_time_does_not_consume_the_apply_window_after_a_disconnect() {
        // SSH setup takes 50 ms and the password works 100 ms into the 120 ms
        // apply window. Counting setup against the window would leave only
        // 70 ms, so the login would be abandoned before it works.
        let mut driver = TimedDriver::new(Duration::from_millis(50), Duration::from_millis(100));

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::Changed);
        assert_eq!(*driver.changes.lock().unwrap(), 1);
    }

    /// Driver whose probe jumps the clock past the deadline and then reports
    /// the password usable, as a login that finishes late does.
    struct LateProbeDriver {
        finish_after: Duration,
    }

    impl AdminPasswordRecoveryDriver for LateProbeDriver {
        async fn probe_login(&self, _password: &str, _check: LoginCheck) -> Result<LoginProbe> {
            tokio::time::advance(self.finish_after).await;

            Ok(LoginProbe::Usable)
        }

        async fn change_factory_password(
            &self,
            _new_password: &str,
            _apply_timeout: Duration,
            _persistence: Persistence,
        ) -> Result<FactoryPasswordChange> {
            unreachable!("not used by the login poll")
        }

        async fn persist_recovered_password(
            &mut self,
            _new_password: &str,
            _save: SavePlan,
        ) -> std::result::Result<(), PersistFailure> {
            unreachable!("not used by the login poll")
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_login_that_becomes_usable_after_the_deadline_is_not_accepted() {
        let driver = LateProbeDriver {
            finish_after: Duration::from_millis(101),
        };

        let result = wait_for_usable_login(
            &driver,
            "new-pw",
            LoginCheck::NvueVersion,
            Duration::from_millis(100),
            Duration::from_millis(5),
        )
        .await;

        assert!(result.is_err(), "a probe ready at 101 ms must not count");
    }

    #[tokio::test(start_paused = true)]
    async fn no_probe_starts_once_the_window_is_spent() {
        let driver = FakeDriver::new(vec![rejected(), usable()]);

        // The pause ends exactly at the deadline, so the ready second probe
        // must not run.
        let last = wait_for_usable_login(
            &driver,
            "new-pw",
            LoginCheck::NvueVersion,
            Duration::from_millis(50),
            Duration::from_millis(50),
        )
        .await
        .unwrap_err();

        assert!(matches!(last, LoginObservation::Rejected));
        assert_eq!(driver.events(), ["probe:new-pw"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_confirmed_save_is_not_reported_as_a_failed_save_when_verification_fails() {
        let mut probes = vec![rejected()];
        probes.extend(
            (0..100).map(|_| Ok(LoginProbe::Unusable(RmsError::internal("nv: not ready")))),
        );

        let mut driver =
            FakeDriver::new(probes).changing(Ok(FactoryPasswordChange::AppliedAndSaved));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert!(
            error.message.contains("configuration saved"),
            "{}",
            error.message
        );
        assert!(
            !is_password_applied_persistence_failure(&error.message),
            "{}",
            error.message
        );
    }

    #[tokio::test]
    async fn a_credential_refresh_failure_after_a_confirmed_save_is_not_a_failed_save() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::AppliedAndSaved))
            .persisting(Err(RmsError::unavailable("build HTTP client failed")));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Unavailable);
        assert!(
            error.message.contains("refreshing credentials failed")
                && error.message.contains("build HTTP client failed"),
            "{}",
            error.message
        );
        assert!(
            !is_password_applied_persistence_failure(&error.message),
            "{}",
            error.message
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreachable_switch_is_not_reported_as_a_rejected_password() {
        let unreachable = || {
            Err(RmsError::new(
                ErrorCode::ConnectionRefused,
                "connection refused",
            ))
        };

        let mut probes = vec![rejected()];
        probes.extend((0..100).map(|_| unreachable()));

        let deadline = Instant::now() + Duration::from_millis(120);

        let mut driver =
            FakeDriver::new(probes).changing(Ok(FactoryPasswordChange::Disconnected {
                apply_deadline: deadline,
            }));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::ConnectionRefused);
        assert!(
            error.message.contains("could not verify")
                && error.message.contains("connection refused"),
            "{}",
            error.message
        );
        assert!(!error.message.contains("not accepted"), "{}", error.message);
    }

    #[tokio::test]
    async fn recovery_reconciles_an_expired_apply_window_and_succeeds_if_the_password_works() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::ApplyWindowExpired));

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::Changed);
        assert_eq!(driver.events().last().unwrap(), "persist:new-pw");
    }

    #[tokio::test]
    async fn recovery_reports_a_timeout_without_acting_on_a_possibly_pending_commit() {
        let mut driver = FakeDriver::new(vec![rejected()])
            .changing(Ok(FactoryPasswordChange::ApplyWindowExpired));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Timeout);
        assert!(error.message.contains("left the pending commit alone"));

        // One factory change, no second attempt and no save.
        let events = driver.events();

        assert_eq!(events.iter().filter(|e| e.starts_with("change")).count(), 1);
        assert!(!events.iter().any(|e| e.starts_with("persist")));
    }

    #[tokio::test]
    async fn recovery_reports_applied_but_unpersisted_when_the_save_fails() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied))
            .persisting(Err(RmsError::unavailable("disk full")));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Unavailable);
        assert!(is_password_applied_persistence_failure(&error.message));
        assert!(error.message.contains("disk full"));
    }

    fn plan_with_budget(budget: Duration) -> RecoveryPlan {
        RecoveryPlan {
            deadline: Some(Instant::now() + budget),
            ..fast_plan()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_apply_wait_is_capped_by_the_recovery_budget() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied));

        recover_factory_admin_password(
            &mut driver,
            "new-pw",
            plan_with_budget(Duration::from_millis(50)),
        )
        .await
        .unwrap();

        assert!(
            driver.events().contains(&"change:new-pw:50ms".to_owned()),
            "{:?}",
            driver.events()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn no_factory_change_starts_once_the_recovery_budget_is_spent() {
        let mut driver = FakeDriver::new(vec![rejected()]);

        let error =
            recover_factory_admin_password(&mut driver, "new-pw", plan_with_budget(Duration::ZERO))
                .await
                .unwrap_err();

        assert_eq!(error.code, ErrorCode::Timeout);
        assert!(!is_factory_change_unconfirmed(&error.message));
        assert_eq!(driver.events(), ["probe:new-pw"], "no factory login");
    }

    #[tokio::test(start_paused = true)]
    async fn post_submission_verification_is_bounded_by_the_recovery_budget() {
        let mut driver = FakeDriver::new(
            std::iter::once(rejected())
                .chain((0..200).map(|_| rejected()))
                .collect(),
        )
        .changing(Ok(FactoryPasswordChange::Disconnected {
            apply_deadline: Instant::now() + Duration::from_secs(600),
        }));

        let started = Instant::now();

        let error = recover_factory_admin_password(
            &mut driver,
            "new-pw",
            plan_with_budget(Duration::from_millis(100)),
        )
        .await
        .unwrap_err();

        assert!(started.elapsed() <= Duration::from_millis(150));
        assert!(is_factory_change_unconfirmed(&error.message));
        assert_eq!(
            driver
                .events()
                .iter()
                .filter(|event| event.starts_with("change:"))
                .count(),
            1,
            "reconciliation must not issue another write"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unconfirmed_factory_change_is_marked_for_callers() {
        for change in [
            FactoryPasswordChange::ApplyWindowExpired,
            FactoryPasswordChange::Disconnected {
                apply_deadline: Instant::now(),
            },
        ] {
            let mut driver = FakeDriver::new(vec![rejected()]).changing(Ok(change));

            let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
                .await
                .unwrap_err();

            assert!(
                is_factory_change_unconfirmed(&error.message),
                "{change:?}: {}",
                error.message
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_unreachable_switch_after_a_confirmed_change_is_not_marked_unconfirmed() {
        let mut driver = FakeDriver::new(vec![
            rejected(),
            Err(RmsError::connection_refused("refused")),
        ])
        .changing(Ok(FactoryPasswordChange::Applied));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert!(!is_factory_change_unconfirmed(&error.message));
    }

    #[tokio::test]
    async fn recovery_probes_with_the_selected_login_check() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied));

        let plan = RecoveryPlan {
            login_check: LoginCheck::BinaryPresent,
            ..fast_plan()
        };

        recover_factory_admin_password(&mut driver, "new-pw", plan)
            .await
            .unwrap();

        assert_eq!(
            driver.checks(),
            [LoginCheck::BinaryPresent, LoginCheck::BinaryPresent]
        );
        assert_eq!(
            LoginCheck::BinaryPresent.command(),
            NVOS_INSTALLATION_PROBE_COMMAND
        );
        assert_eq!(LoginCheck::NvueVersion.command(), "nv show system version");
    }

    #[tokio::test]
    async fn the_selected_persistence_reaches_the_factory_password_change() {
        for persistence in [Persistence::Save, Persistence::Deferred] {
            let mut driver = FakeDriver::new(vec![rejected(), usable()])
                .changing(Ok(FactoryPasswordChange::Applied));

            let plan = RecoveryPlan {
                persistence,
                ..fast_plan()
            };

            recover_factory_admin_password(&mut driver, "new-pw", plan)
                .await
                .unwrap();

            assert_eq!(driver.persistences(), [persistence]);
        }
    }

    #[tokio::test]
    async fn deferred_persistence_leaves_the_save_to_the_caller() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied));

        let plan = RecoveryPlan {
            persistence: Persistence::Deferred,
            ..fast_plan()
        };

        recover_factory_admin_password(&mut driver, "new-pw", plan)
            .await
            .unwrap();

        assert_eq!(driver.events().last().unwrap(), "persist:new-pw:deferred");
    }

    #[tokio::test]
    async fn a_save_made_in_the_password_change_session_wins_over_deferral() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::AppliedAndSaved));

        let plan = RecoveryPlan {
            persistence: Persistence::Deferred,
            ..fast_plan()
        };

        recover_factory_admin_password(&mut driver, "new-pw", plan)
            .await
            .unwrap();

        assert_eq!(
            driver.events().last().unwrap(),
            "persist:new-pw:already-saved"
        );
    }

    #[tokio::test]
    async fn deferred_persistence_refreshes_credentials_without_saving() {
        let server = MockServer::start().await;

        mount_nvue_save(&server, 200, 0).await;

        let (exec, commands) = recording_ssh(Ok(String::new()));

        let mut switch = SwitchGb200Nvidia::for_test(&server.uri())
            .with_host_credentials_for_test("admin", "stale-password")
            .with_ssh_exec_for_test(exec);

        switch
            .persist_recovered_password("next-password", SavePlan::Deferred)
            .await
            .unwrap();

        assert!(commands.lock().unwrap().is_empty(), "SSH must not be used");
        server.verify().await;

        assert!(
            switch
                .nvue_client()
                .unwrap()
                .credentials_match("admin", "next-password")
        );
    }

    #[tokio::test]
    async fn a_rejected_save_login_is_reported_as_a_persistence_failure_not_a_rejection() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied))
            .persisting(Err(RmsError::unauthenticated("SSH credentials rejected")));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Internal);
        assert!(is_password_applied_persistence_failure(&error.message));
        assert!(error.message.contains("SSH credentials rejected"));
    }

    #[tokio::test]
    async fn a_rejected_credential_refresh_after_a_confirmed_save_is_not_a_rejection() {
        let mut driver = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::AppliedAndSaved))
            .persisting(Err(RmsError::unauthenticated("credentials rejected")));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::Internal);
        assert!(error.message.contains("refreshing credentials failed"));
    }

    #[tokio::test]
    async fn the_factory_password_is_rejected_as_a_replacement_before_any_ssh() {
        let mut switch = SwitchGb200Nvidia::for_test("http://127.0.0.1:1")
            .with_host_credentials_for_test("admin", "stale-password")
            .with_ssh_password_recovery_for_test(|_, _| {
                panic!("recovery must not start with the factory password")
            });

        let error = switch
            .recover_admin_password_after_boot(FACTORY_ADMIN_PASSWORD)
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::InvalidArgument);
        assert!(error.message.contains("factory-default"));
    }

    #[tokio::test]
    async fn retry_after_a_failed_save_saves_without_changing_the_password_again() {
        // First attempt: password applied, save failed.
        let mut first = FakeDriver::new(vec![rejected(), usable()])
            .changing(Ok(FactoryPasswordChange::Applied))
            .persisting(Err(RmsError::unavailable("disk full")));

        recover_factory_admin_password(&mut first, "new-pw", fast_plan())
            .await
            .unwrap_err();

        // Retry: the requested password now authenticates, so only save.
        let mut retry = FakeDriver::new(vec![usable()]);

        let outcome = recover_factory_admin_password(&mut retry, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::AlreadyApplied);
        assert_eq!(retry.events(), ["probe:new-pw", "persist:new-pw"]);
    }

    #[tokio::test]
    async fn recovery_reports_applied_but_unpersisted_when_the_session_is_not_usable() {
        let unusable = || Ok(LoginProbe::Unusable(RmsError::internal("nv: not ready")));

        // Enough results to outlast the validation window.
        let mut probes = vec![rejected()];
        probes.extend((0..100).map(|_| unusable()));

        let mut driver = FakeDriver::new(probes).changing(Ok(FactoryPasswordChange::Applied));

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert!(is_password_applied_persistence_failure(&error.message));
        assert!(error.message.contains("nv: not ready"));
        assert!(!driver.events().iter().any(|e| e.starts_with("persist")));
    }

    #[tokio::test]
    async fn recovery_waits_for_an_accepted_password_whose_session_is_not_ready_yet() {
        let mut driver = FakeDriver::new(vec![
            Ok(LoginProbe::Unusable(RmsError::internal(
                "enrollment pending",
            ))),
            usable(),
        ]);

        let outcome = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap();

        assert_eq!(outcome, RecoveryOutcome::AlreadyApplied);
        assert!(!driver.events().iter().any(|e| e.starts_with("change")));
    }

    #[tokio::test]
    async fn recovery_propagates_factory_login_and_prompt_failures_without_verifying() {
        for code in [ErrorCode::Unauthenticated, ErrorCode::Internal] {
            let mut driver = FakeDriver::new(vec![rejected()])
                .changing(Err(RmsError::new(code, "factory flow failed")));

            let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
                .await
                .unwrap_err();

            assert_eq!(error.code, code);
            assert_eq!(driver.events().len(), 2, "{:?}", driver.events());
        }
    }

    #[tokio::test]
    async fn recovery_propagates_an_unreachable_switch_before_any_change() {
        let mut driver = FakeDriver::new(vec![Err(RmsError::new(
            ErrorCode::ConnectionRefused,
            "no route",
        ))]);

        let error = recover_factory_admin_password(&mut driver, "new-pw", fast_plan())
            .await
            .unwrap_err();

        assert_eq!(error.code, ErrorCode::ConnectionRefused);
        assert_eq!(driver.events(), ["probe:new-pw"]);
    }

    // ── Persistence through NVUE with an SSH fallback ───────────────

    async fn mount_nvue_save(server: &MockServer, status: u16, expected_calls: u64) {
        Mock::given(method("PATCH"))
            .and(path("/nvue_v1/revision/applied"))
            .respond_with(ResponseTemplate::new(status).set_body_json(serde_json::json!({})))
            .expect(expected_calls)
            .mount(server)
            .await;
    }

    /// Commands the fake SSH seam has received.
    type RecordedCommands = Arc<Mutex<Vec<String>>>;

    fn recording_ssh(
        reply: Result<String>,
    ) -> (
        impl Fn(&str) -> Result<String> + Send + Sync + 'static,
        RecordedCommands,
    ) {
        let commands = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&commands);
        let reply = Mutex::new(Some(reply));

        (
            move |command: &str| {
                recorded.lock().unwrap().push(command.to_owned());

                reply
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap_or_else(|| Ok(String::new()))
            },
            commands,
        )
    }

    #[tokio::test]
    async fn persisting_a_recovered_password_prefers_nvue_and_refreshes_credentials() {
        let server = MockServer::start().await;

        mount_nvue_save(&server, 200, 1).await;

        let (exec, commands) = recording_ssh(Ok(String::new()));

        let mut switch = SwitchGb200Nvidia::for_test(&server.uri())
            .with_host_credentials_for_test("admin", "stale-password")
            .with_ssh_exec_for_test(exec);

        switch
            .persist_recovered_password("next-password", SavePlan::Perform)
            .await
            .unwrap();

        assert!(commands.lock().unwrap().is_empty(), "SSH must not be used");
        server.verify().await;

        assert!(
            switch
                .nvue_client()
                .unwrap()
                .credentials_match("admin", "next-password")
        );
    }

    #[tokio::test]
    async fn persisting_skips_the_save_when_the_password_change_session_already_saved() {
        let server = MockServer::start().await;

        // No NVUE save and no SSH command: only the credentials are refreshed.
        mount_nvue_save(&server, 200, 0).await;

        let (exec, commands) = recording_ssh(Ok(String::new()));

        let mut switch = SwitchGb200Nvidia::for_test(&server.uri())
            .with_host_credentials_for_test("admin", "stale-password")
            .with_ssh_exec_for_test(exec);

        switch
            .persist_recovered_password("next-password", SavePlan::AlreadySaved)
            .await
            .unwrap();

        assert!(commands.lock().unwrap().is_empty(), "SSH must not be used");
        server.verify().await;

        assert!(
            switch
                .nvue_client()
                .unwrap()
                .credentials_match("admin", "next-password")
        );
    }

    #[tokio::test]
    async fn persisting_a_recovered_password_falls_back_to_ssh_when_nvue_cannot_save() {
        let server = MockServer::start().await;

        // NVUE rejects both save paths, as when its TLS is not ready.
        mount_nvue_save(&server, 503, 1).await;

        let (exec, commands) = recording_ssh(Ok(String::new()));

        let mut switch = SwitchGb200Nvidia::for_test(&server.uri())
            .with_host_credentials_for_test("admin", "stale-password")
            .with_ssh_exec_for_test(exec);

        switch
            .persist_recovered_password("next-password", SavePlan::Perform)
            .await
            .unwrap();

        assert_eq!(*commands.lock().unwrap(), ["nv config save"]);

        assert!(
            switch
                .nvue_client()
                .unwrap()
                .credentials_match("admin", "next-password")
        );
    }

    #[tokio::test]
    async fn persisting_a_recovered_password_fails_when_the_ssh_save_fails_too() {
        let server = MockServer::start().await;

        mount_nvue_save(&server, 503, 1).await;

        let (exec, _commands) = recording_ssh(Err(RmsError::internal("disk full")));

        let mut switch = SwitchGb200Nvidia::for_test(&server.uri())
            .with_host_credentials_for_test("admin", "stale-password")
            .with_ssh_exec_for_test(exec);

        let error = switch
            .persist_recovered_password("next-password", SavePlan::Perform)
            .await
            .unwrap_err();

        assert!(!error.config_saved);
        assert!(
            error
                .error
                .message
                .contains("nv config save over SSH failed")
        );
        assert!(error.error.message.contains("disk full"));
    }

    #[tokio::test]
    async fn a_credential_refresh_failure_after_the_ssh_save_is_not_a_failed_save() {
        let (exec, commands) = recording_ssh(Ok(String::new()));

        let mut switch =
            SwitchGb200Nvidia::for_test("http://127.0.0.1:1").with_ssh_exec_for_test(exec);
        switch.nvue = None;

        let failure = switch
            .persist_recovered_password("next-password", SavePlan::Perform)
            .await
            .unwrap_err();

        assert_eq!(*commands.lock().unwrap(), ["nv config save"]);
        assert!(failure.config_saved);
    }

    #[test]
    fn persistence_failure_marker_is_recognized_only_as_a_message_prefix() {
        let error = password_applied_persistence_failure(ErrorCode::Internal, "disk full");

        assert!(is_password_applied_persistence_failure(&error.message));
        assert!(!is_password_applied_persistence_failure(
            "failed: password applied; persistence failed"
        ));
    }

    #[tokio::test]
    async fn password_admission_probes_are_read_only_and_restrict_candidate_credentials() {
        for (target_user, candidate_status, expected_code) in [
            ("operator", 200, None),
            ("operator", 401, Some(ErrorCode::Unauthenticated)),
            ("operator", 408, Some(ErrorCode::Timeout)),
            ("operator", 503, Some(ErrorCode::Unavailable)),
            ("operator", 418, Some(ErrorCode::Internal)),
            ("other-user", 200, Some(ErrorCode::Unauthenticated)),
        ] {
            let nvue = MockServer::start().await;

            Mock::given(method("GET"))
                .and(path("/nvue_v1/system"))
                .and(basic_auth("operator", "current-password"))
                .respond_with(ResponseTemplate::new(401))
                .expect(1)
                .mount(&nvue)
                .await;

            Mock::given(method("GET"))
                .and(path("/nvue_v1/system"))
                .and(basic_auth(target_user, "next-password"))
                .respond_with(ResponseTemplate::new(candidate_status))
                .expect(u64::from(target_user == "operator"))
                .mount(&nvue)
                .await;

            let switch = SwitchGb200Nvidia::for_test(&nvue.uri())
                .with_host_credentials_for_test("operator", "current-password");

            let result = switch
                .authenticate_system_user_password_update(target_user, "next-password")
                .await;

            if let Some(code) = expected_code {
                assert_eq!(result.err().unwrap().code, code);
            } else {
                assert!(result.unwrap().is_some());
            }

            let requests = nvue.received_requests().await.unwrap();

            assert!(
                requests
                    .iter()
                    .all(|request| request.method == wiremock::http::Method::Get)
            );

            assert_eq!(
                switch.require_host_credentials().unwrap().1.expose_secret(),
                "current-password"
            );

            nvue.verify().await;
        }
    }

    #[tokio::test]
    async fn refresh_http_credentials_does_not_mutate_password_when_nvue_client_missing() {
        let mut switch = SwitchGb200Nvidia::for_test("http://127.0.0.1:1");
        switch.nvue = None;

        let result = switch.refresh_http_credentials("new-password").await;

        assert!(
            result.is_err(),
            "refresh should fail before touching in-memory credentials"
        );

        let password = switch
            .host_endpoint
            .as_ref()
            .and_then(|endpoint| endpoint.credentials.as_ref())
            .and_then(EndpointCredentials::user_pass)
            .map(|(_, password)| password.to_owned())
            .expect("host endpoint credentials should still be present");

        assert_eq!(
            password, "test-password",
            "in-memory credentials must not change when the NVUE update never ran"
        );
    }
}
