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

use std::time::Duration;

use russh::ChannelMsg;
use secrecy::ExposeSecret;
use tokio_util::sync::CancellationToken;

use super::error::SshError;
use super::exec::{SSH_OUTPUT_CONTEXT_MAX_CHARS, SshExecOutput};
use super::logging::{
    SSH_LOG_COMMAND_MAX_CHARS, scrub_password_recovery_transcript, ssh_command_log_value,
    strip_ssh_command_text,
};
use super::request::{ChannelRequestEvent, channel_request_event};
use super::{SshClient, SshEndpoint};
use crate::utilities::error::{ErrorCode, RmsError};

fn disconnected_client() -> SshClient {
    SshClient {
        host: "10.0.0.1".to_owned(),
        handle: None,
    }
}

#[test]
fn ssh_endpoint_stores_credentials() {
    let endpoint = SshEndpoint::new("10.0.0.1", "admin", "secret");

    assert_eq!(endpoint.host, "10.0.0.1");
    assert_eq!(endpoint.username, "admin");

    let super::client::SshAuthentication::Password(password) = endpoint.authentication else {
        panic!("normal SSH endpoints must use password authentication");
    };

    assert_eq!(password.expose_secret(), "secret");
}

#[derive(Clone)]
struct SshAuthServer {
    accept_none: bool,
    attempts: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
}

impl russh::server::Handler for SshAuthServer {
    type Error = russh::Error;

    async fn auth_none(
        &mut self,
        user: &str,
    ) -> std::result::Result<russh::server::Auth, Self::Error> {
        self.attempts.lock().unwrap().push(format!("none:{user}"));

        Ok(if self.accept_none {
            russh::server::Auth::Accept
        } else {
            russh::server::Auth::reject()
        })
    }

    async fn auth_password(
        &mut self,
        user: &str,
        password: &str,
    ) -> std::result::Result<russh::server::Auth, Self::Error> {
        self.attempts
            .lock()
            .unwrap()
            .push(format!("password:{user}"));

        Ok(if password == "onie-secret" {
            russh::server::Auth::Accept
        } else {
            russh::server::Auth::reject()
        })
    }
}

#[tokio::test]
async fn try_passwordless_uses_none_then_optional_password_without_changing_password_auth() {
    for (accept_none, prefer_none, username, password, expected_attempts, succeeds) in [
        (true, true, "root", None, vec!["none:root"], true),
        (
            true,
            true,
            "onie",
            Some("onie-secret"),
            vec!["none:onie"],
            true,
        ),
        (
            false,
            true,
            "onie",
            Some("onie-secret"),
            vec!["none:onie", "password:onie"],
            true,
        ),
        (false, true, "root", None, vec!["none:root"], false),
        (
            false,
            true,
            "onie",
            Some("wrong-password"),
            vec!["none:onie", "password:onie"],
            false,
        ),
        (
            true,
            false,
            "admin",
            Some("onie-secret"),
            vec!["password:admin"],
            true,
        ),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let attempts = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

        let server = SshAuthServer {
            accept_none,
            attempts: std::sync::Arc::clone(&attempts),
        };

        let config = russh::server::Config {
            auth_rejection_time: Duration::from_millis(1),
            keys: vec![russh::keys::ssh_key::private::Ed25519Keypair::from_seed(&[7; 32]).into()],
            ..Default::default()
        };

        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();

            let session = russh::server::run_stream(std::sync::Arc::new(config), socket, server)
                .await
                .unwrap();

            session.await.ok();
        });

        let result = if prefer_none {
            SshClient::try_passwordless(
                "127.0.0.1",
                address.port(),
                username,
                password,
                Duration::from_secs(5),
            )
            .await
        } else {
            SshClient::connect(
                SshEndpoint::new("127.0.0.1", username, password.unwrap())
                    .with_port_for_test(address.port()),
                Duration::from_secs(5),
            )
            .await
        };

        match result {
            Ok(client) if succeeds => client.close().await.unwrap(),
            Err(error) if !succeeds => assert_eq!(error.code, ErrorCode::Unauthenticated),
            Ok(client) => {
                client.close().await.unwrap();
                panic!("SSH unexpectedly accepted authentication");
            }
            Err(error) => panic!("SSH unexpectedly rejected authentication: {error}"),
        }

        assert_eq!(*attempts.lock().unwrap(), expected_attempts);
        task.abort();
    }
}

#[tokio::test]
async fn close_without_connect_succeeds() {
    let client = disconnected_client();

    client.close().await.unwrap();
}

#[test]
fn password_recovery_transcript_redacts_echoed_passwords() {
    let transcript = "\
New password: new pass 123
new pass 123
Retype new password:
new pass 123
password=other echoed secret
Retype new password:
password unchanged
authentication token manipulation error";

    let scrubbed = scrub_password_recovery_transcript(transcript, "new pass 123");

    assert!(!scrubbed.contains("new pass 123"));
    assert!(!scrubbed.contains("other echoed secret"));
    assert!(scrubbed.contains("New password: XXXX"));
    assert!(scrubbed.contains("password=XXXX"));
    assert!(scrubbed.contains("Retype new password:\nXXXX"));
    assert!(scrubbed.contains("Retype new password:\npassword unchanged"));
}

#[test]
fn strip_ssh_command_text_removes_the_command_and_keeps_diagnostics() {
    let command = "nv unset system api mtls ca-certificate";
    let message = SshError::CommandFailed {
        host: "sw-01".to_owned(),
        command: ssh_command_log_value(command),
        exit_status: 1,
        output_context: "; stderr: Error: permission denied".to_owned(),
    }
    .to_string();

    // The command has to actually be there, or the test proves nothing.
    assert!(message.contains(command));

    let stripped = strip_ssh_command_text(&message, command);

    assert!(!stripped.contains("nv unset"), "{stripped}");
    assert!(stripped.contains("<command>"), "{stripped}");

    // Everything a caller needs in order to diagnose the failure survives.
    assert!(stripped.contains("sw-01"), "{stripped}");
    assert!(stripped.contains("exit status 1"), "{stripped}");
    assert!(stripped.contains("permission denied"), "{stripped}");
}

/// The error embeds the *redacted, clipped* command, so the stripper has to
/// match that form rather than the raw one it was handed.
#[test]
fn strip_ssh_command_text_matches_the_redacted_and_clipped_form() {
    let secret = "tool --password super-secret --flag keep";
    let redacted = SshError::CommandFailed {
        host: "sw-01".to_owned(),
        command: ssh_command_log_value(secret),
        exit_status: 1,
        output_context: String::new(),
    }
    .to_string();

    let stripped = strip_ssh_command_text(&redacted, secret);
    assert!(!stripped.contains("--password"), "{stripped}");
    assert!(stripped.contains("<command>"), "{stripped}");

    let long = format!("{}{}", "x".repeat(SSH_LOG_COMMAND_MAX_CHARS), "tail");
    let clipped = SshError::CommandFailed {
        host: "sw-01".to_owned(),
        command: ssh_command_log_value(&long),
        exit_status: 1,
        output_context: String::new(),
    }
    .to_string();

    let stripped = strip_ssh_command_text(&clipped, &long);
    assert!(!stripped.contains("xxx"), "{stripped}");
    assert!(stripped.contains("<command>"), "{stripped}");
}

/// A message that never named the command is returned unchanged, so the strip
/// cannot corrupt unrelated transport errors.
#[test]
fn strip_ssh_command_text_leaves_unrelated_messages_alone() {
    let message = "SSH session is not connected";
    assert_eq!(
        strip_ssh_command_text(message, "nv config apply --assume-yes"),
        message
    );
    assert_eq!(strip_ssh_command_text(message, ""), message);
}

#[test]
fn ssh_command_log_value_redacts_and_caps_commands() {
    struct TestCase {
        name: &'static str,
        command: String,
        expected: String,
    }

    let cases = [
        TestCase {
            name: "plain command",
            command: "nv config apply --assume-yes".to_owned(),
            expected: "nv config apply --assume-yes".to_owned(),
        },
        TestCase {
            name: "password field",
            command: "nv set system password=super-secret".to_owned(),
            expected: "nv set system password=XXXX".to_owned(),
        },
        TestCase {
            name: "long password option",
            command: "tool --password super-secret --flag keep".to_owned(),
            expected: "tool --password XXXX --flag keep".to_owned(),
        },
        TestCase {
            name: "bare password argument",
            command: "password super-secret".to_owned(),
            expected: "password XXXX".to_owned(),
        },
        TestCase {
            name: "quoted password option",
            command: "tool --passwd 'super secret' --flag keep".to_owned(),
            expected: "tool --passwd XXXX --flag keep".to_owned(),
        },
        TestCase {
            name: "long command",
            command: format!("{}{}", "x".repeat(SSH_LOG_COMMAND_MAX_CHARS), "tail"),
            expected: format!("{}...", "x".repeat(SSH_LOG_COMMAND_MAX_CHARS)),
        },
    ];

    for case in cases {
        let actual = ssh_command_log_value(&case.command);
        assert_eq!(actual, case.expected, "{}", case.name);
    }
}

#[test]
fn channel_request_event_classifies_confirmation_messages() {
    struct TestCase {
        name: &'static str,
        message: Option<ChannelMsg>,
        expected: &'static str,
    }

    let cases = [
        TestCase {
            name: "request accepted",
            message: Some(ChannelMsg::Success),
            expected: "confirmed",
        },
        TestCase {
            name: "request rejected",
            message: Some(ChannelMsg::Failure),
            expected: "rejected",
        },
        TestCase {
            name: "channel closed",
            message: Some(ChannelMsg::Close),
            expected: "closed",
        },
        TestCase {
            name: "receiver closed",
            message: None,
            expected: "closed",
        },
        TestCase {
            name: "non-confirmation message",
            message: Some(ChannelMsg::ExitStatus { exit_status: 0 }),
            expected: "deferred",
        },
    ];

    for case in cases {
        let actual = match channel_request_event(case.message) {
            ChannelRequestEvent::Confirmed => "confirmed",
            ChannelRequestEvent::Rejected { details } => {
                assert!(!details.is_empty(), "{}", case.name);
                "rejected"
            }
            ChannelRequestEvent::Closed { details } => {
                assert!(!details.is_empty(), "{}", case.name);
                "closed"
            }
            ChannelRequestEvent::Deferred(_) => "deferred",
        };

        assert_eq!(actual, case.expected, "{}", case.name);
    }
}

#[tokio::test]
async fn exec_without_connect_returns_failed_precondition() {
    let client = disconnected_client();

    let err = client
        .exec("ls", SshClient::DEFAULT_TIMEOUT)
        .await
        .unwrap_err();

    assert_eq!(err.code, ErrorCode::FailedPrecondition);
}

#[test]
fn exec_output_rejects_non_zero_exit_status_with_stderr() {
    let output = SshExecOutput {
        stdout: b"ignored stdout".to_vec(),
        stderr: b"nv action failed".to_vec(),
        exit_status: Some(1),
        exit_signal: None,
    };

    let err = output
        .into_stdout("10.0.0.1", "nv action import")
        .unwrap_err();

    let err = RmsError::from(err);

    assert_eq!(err.code, ErrorCode::Internal);
    assert!(err.message.contains("10.0.0.1"));
    assert!(err.message.contains("exit status 1"));
    assert!(err.message.contains("nv action failed"));
}

#[test]
fn exec_output_rejects_signal_with_stderr_context() {
    let output = SshExecOutput {
        stdout: Vec::new(),
        stderr: b"terminated".to_vec(),
        exit_status: None,
        exit_signal: Some("KILL: killed".to_owned()),
    };

    let err = output.into_stdout("10.0.0.1", "reboot").unwrap_err();
    let err = RmsError::from(err);

    assert_eq!(err.code, ErrorCode::Internal);
    assert!(err.message.contains("terminated by signal KILL: killed"));
    assert!(err.message.contains("stderr: terminated"));
}

#[test]
fn exec_output_rejects_missing_exit_status_with_stdout_context() {
    let output = SshExecOutput {
        stdout: b"partial output".to_vec(),
        stderr: Vec::new(),
        exit_status: None,
        exit_signal: None,
    };

    let err = output.into_stdout("10.0.0.1", "show version").unwrap_err();
    let err = RmsError::from(err);

    assert_eq!(err.code, ErrorCode::Internal);
    assert!(err.message.contains("completed without exit status"));
    assert!(err.message.contains("stdout: partial output"));
}

#[test]
fn exec_output_error_context_redacts_and_caps_remote_output() {
    let error_for_stderr = |stderr| {
        let output = SshExecOutput {
            stdout: Vec::new(),
            stderr,
            exit_status: Some(1),
            exit_signal: None,
        };

        output
            .into_stdout("10.0.0.1", "nv config apply")
            .map_err(RmsError::from)
            .unwrap_err()
    };

    let stderr = format!(
        "password=super-secret\n{}tail-marker",
        "x".repeat(SSH_OUTPUT_CONTEXT_MAX_CHARS + 50)
    );

    let err = error_for_stderr(stderr.into_bytes());

    assert!(err.message.contains("password=XXXX"));
    assert!(err.message.contains("..."));
    assert!(!err.message.contains("super-secret"));
    assert!(!err.message.contains("tail-marker"));

    let err = error_for_stderr(b"tool --password super-secret --flag keep".to_vec());

    assert!(err.message.contains("--password XXXX --flag keep"));
    assert!(!err.message.contains("super-secret"));
}

#[test]
fn exec_output_returns_stdout_for_zero_exit_status() {
    let output = SshExecOutput {
        stdout: b"ok\n".to_vec(),
        stderr: Vec::new(),
        exit_status: Some(0),
        exit_signal: None,
    };

    let stdout = output.into_stdout("10.0.0.1", "echo ok").unwrap();
    assert_eq!(stdout, "ok\n");
}

#[test]
fn ssh_error_conversion_preserves_rms_codes() {
    struct TestCase {
        error: SshError,
        expected: ErrorCode,
    }

    let cases = [
        TestCase {
            error: SshError::NotConnected,
            expected: ErrorCode::FailedPrecondition,
        },
        TestCase {
            error: SshError::Timeout {
                operation: "connect",
                host: "10.0.0.1".to_owned(),
                timeout_secs: 30,
            },
            expected: ErrorCode::Timeout,
        },
        TestCase {
            error: SshError::ConnectFailed {
                host: "10.0.0.1".to_owned(),
                details: "refused".to_owned(),
            },
            expected: ErrorCode::ConnectionRefused,
        },
        TestCase {
            error: SshError::AuthFailed {
                host: "10.0.0.1".to_owned(),
                details: "connection closed".to_owned(),
            },
            expected: ErrorCode::InvalidArgument,
        },
        TestCase {
            error: SshError::AuthRejected {
                host: "10.0.0.1".to_owned(),
            },
            expected: ErrorCode::Unauthenticated,
        },
        TestCase {
            error: SshError::Unavailable {
                operation: "command execution",
                details: "closed".to_owned(),
            },
            expected: ErrorCode::Unavailable,
        },
        TestCase {
            error: SshError::Cancelled {
                operation: "SFTP remote file write",
                host: "10.0.0.1".to_owned(),
            },
            expected: ErrorCode::Cancelled,
        },
        TestCase {
            error: SshError::RemoteFileNotFound {
                path: "/tmp/fw.bin".to_owned(),
                details: "missing".to_owned(),
            },
            expected: ErrorCode::NotFound,
        },
        TestCase {
            error: SshError::CommandMissingExitStatus {
                host: "10.0.0.1".to_owned(),
                command: "show version".to_owned(),
                output_context: String::new(),
            },
            expected: ErrorCode::Internal,
        },
    ];

    for case in cases {
        let err = RmsError::from(case.error);
        assert_eq!(err.code, case.expected);
    }
}

#[tokio::test]
async fn sftp_upload_without_connect_returns_failed_precondition() {
    let client = disconnected_client();

    let err = client
        .sftp_upload(
            "/tmp/fw.bin",
            "/remote/fw.bin",
            SshClient::UPLOAD_TIMEOUT,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();

    assert_eq!(err.code, ErrorCode::FailedPrecondition);
}

#[tokio::test]
async fn sftp_file_size_without_connect_returns_failed_precondition() {
    let client = disconnected_client();
    let err = client.sftp_file_size("/remote/fw.bin").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
}

#[tokio::test]
async fn complete_expired_password_change_without_connect_returns_failed_precondition() {
    let client = disconnected_client();

    let err = client
        .complete_expired_password_change("newpass", Duration::from_secs(1))
        .await
        .unwrap_err();

    assert_eq!(err.code, ErrorCode::FailedPrecondition);
}

#[tokio::test]
async fn complete_expired_password_change_empty_password_rejected_precondition() {
    // Without a connected session, the client fails before validating the new
    // password. Keep this behavior stable for callers that check connection
    // state first.
    let client = disconnected_client();

    let err = client
        .complete_expired_password_change("", Duration::from_secs(1))
        .await
        .unwrap_err();

    assert_eq!(err.code, ErrorCode::FailedPrecondition);
}

#[derive(Clone, Copy, Debug)]
enum RebootReply {
    CloseBeforeConfirmation,
    CloseAfterConfirmation,
    Timeout,
    SuccessfulExit,
    Reject,
    NonzeroExit,
    NonzeroBeforeConfirmation,
    NonzeroWithoutConfirmation,
}

struct RebootReplyServer(RebootReply);

impl russh::server::Handler for RebootReplyServer {
    type Error = russh::Error;

    async fn auth_none(
        &mut self,
        _user: &str,
    ) -> std::result::Result<russh::server::Auth, Self::Error> {
        Ok(russh::server::Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        _channel: russh::Channel<russh::server::Msg>,
        reply: russh::server::ChannelOpenHandle,
        _session: &mut russh::server::Session,
    ) -> std::result::Result<(), Self::Error> {
        reply.accept().await;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        channel: russh::ChannelId,
        _data: &[u8],
        session: &mut russh::server::Session,
    ) -> std::result::Result<(), Self::Error> {
        match self.0 {
            RebootReply::CloseBeforeConfirmation => session.close(channel)?,
            RebootReply::CloseAfterConfirmation => {
                session.channel_success(channel)?;
                session.close(channel)?;
            }
            RebootReply::SuccessfulExit => {
                session.channel_success(channel)?;
                session.exit_status_request(channel, 0)?;
                session.eof(channel)?;
                session.close(channel)?;
            }
            RebootReply::Timeout => session.channel_success(channel)?,
            RebootReply::Reject => session.channel_failure(channel)?,
            RebootReply::NonzeroWithoutConfirmation => session.exit_status_request(channel, 1)?,
            RebootReply::NonzeroBeforeConfirmation => {
                session.exit_status_request(channel, 1)?;
                session.close(channel)?;
            }
            RebootReply::NonzeroExit => {
                session.channel_success(channel)?;
                session.exit_status_request(channel, 1)?;
                session.close(channel)?;
            }
        }

        Ok(())
    }
}

// Shared by transport and switch dispatch tests so both exercise actual SSH
// channel messages rather than the switch's command-execution test double.
async fn reboot_reply_client_for_test(
    reply: RebootReply,
) -> (SshClient, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let config = russh::server::Config {
        keys: vec![russh::keys::ssh_key::private::Ed25519Keypair::from_seed(&[7; 32]).into()],
        ..Default::default()
    };

    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();

        let session = russh::server::run_stream(
            std::sync::Arc::new(config),
            socket,
            RebootReplyServer(reply),
        )
        .await
        .unwrap();

        session.await.ok();
    });

    let mut handle = russh::client::connect(
        std::sync::Arc::new(russh::client::Config::default()),
        address,
        super::client::SshHandler,
    )
    .await
    .unwrap();

    handle.authenticate_none("admin").await.unwrap();

    (
        SshClient {
            host: address.ip().to_string(),
            handle: Some(handle),
        },
        task,
    )
}

#[tokio::test]
async fn reboot_execution_allows_uncertain_replies_but_preserves_explicit_failures() {
    for rebooting in [false, true] {
        for reply in [
            RebootReply::CloseBeforeConfirmation,
            RebootReply::CloseAfterConfirmation,
            RebootReply::Timeout,
            RebootReply::SuccessfulExit,
            RebootReply::Reject,
            RebootReply::NonzeroExit,
            RebootReply::NonzeroBeforeConfirmation,
            RebootReply::NonzeroWithoutConfirmation,
        ] {
            let (client, task) = reboot_reply_client_for_test(reply).await;

            let result = if rebooting {
                client
                    .exec_for_reboot("mock factory reset", Duration::from_millis(250))
                    .await
            } else {
                client
                    .exec("mock factory reset", Duration::from_millis(250))
                    .await
            };

            client.close().await.unwrap();
            task.abort();

            let uncertain = matches!(
                reply,
                RebootReply::CloseBeforeConfirmation
                    | RebootReply::CloseAfterConfirmation
                    | RebootReply::Timeout
            );

            let expected = matches!(reply, RebootReply::SuccessfulExit) || rebooting && uncertain;

            assert_eq!(result.is_ok(), expected, "{reply:?}: {result:?}");
        }
    }
}

#[tokio::test]
async fn switch_factory_reset_dispatch_uses_reboot_execution_only_for_the_reset_command() {
    use crate::nodes::switch_gb200_nvidia::SwitchGb200Nvidia;

    use nvswitch_cli::{NvCommand, NvConfigOperation, SwitchCommand};

    for rebooting in [false, true] {
        let (client, task) =
            reboot_reply_client_for_test(RebootReply::CloseAfterConfirmation).await;

        let switch = SwitchGb200Nvidia::for_test("http://127.0.0.1");
        let cli = switch.nv_cli_over(client).unwrap();

        let command = SwitchCommand::Nv(if rebooting {
            NvCommand::factory_reset()
        } else {
            NvCommand::config(NvConfigOperation::Save)
        });

        let result = cli.run(command).await;

        drop(cli);
        task.abort();

        assert_eq!(result.is_ok(), rebooting, "{result:?}");
    }
}

#[test]
fn session_config_defaults_the_inactivity_limit_to_the_connect_timeout() {
    let config = super::client::session_config(Duration::from_secs(30), None);

    assert_eq!(config.inactivity_timeout, Some(Duration::from_secs(30)));
}

#[test]
fn session_config_keeps_an_explicit_inactivity_limit_independent_of_the_connect_timeout() {
    let config =
        super::client::session_config(Duration::from_millis(300), Some(Duration::from_secs(30)));

    assert_eq!(config.inactivity_timeout, Some(Duration::from_secs(30)));
}

#[test]
fn recovery_inactivity_timeout_covers_the_apply_and_connect_windows() {
    let timeout = super::password::recovery_inactivity_timeout(
        Duration::from_secs(5),
        Duration::from_secs(60),
    );

    assert_eq!(timeout, Duration::from_secs(65));
}

#[test]
fn recovery_inactivity_timeout_saturates_instead_of_overflowing() {
    let timeout =
        super::password::recovery_inactivity_timeout(Duration::from_secs(5), Duration::MAX);

    assert_eq!(timeout, Duration::MAX);
}

/// Connect and authentication budget for the quiet-session tests.
///
/// It must cover a full SSH handshake on a loaded CI runner, so it cannot be
/// tiny. The tests prove limits by staying silent for longer than this.
const QUIET_TEST_CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the quiet-session tests stay silent: comfortably past
/// [`QUIET_TEST_CONNECT_TIMEOUT`].
const QUIET_TEST_SILENCE: Duration = Duration::from_secs(4);

/// Fake sshd that accepts any password and then never sends another byte.
struct SilentServer;

impl russh::server::Handler for SilentServer {
    type Error = russh::Error;

    async fn auth_password(
        &mut self,
        _user: &str,
        _password: &str,
    ) -> std::result::Result<russh::server::Auth, Self::Error> {
        Ok(russh::server::Auth::Accept)
    }
}

/// Connect to a [`SilentServer`] with the given limits and report whether the
/// transport still considers the session open after `quiet_for`.
async fn session_open_after_silence(
    connect_for_test: impl AsyncFnOnce(SshEndpoint) -> SshClient,
    quiet_for: Duration,
) -> bool {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let config = russh::server::Config {
        keys: vec![russh::keys::ssh_key::private::Ed25519Keypair::from_seed(&[7; 32]).into()],
        ..Default::default()
    };

    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();

        let session = russh::server::run_stream(std::sync::Arc::new(config), socket, SilentServer)
            .await
            .unwrap();

        session.await.ok();
    });

    let endpoint = SshEndpoint::new("127.0.0.1", "admin", "admin").with_port_for_test(port);
    let client = connect_for_test(endpoint).await;

    tokio::time::sleep(quiet_for).await;

    let open = !client.handle.as_ref().unwrap().is_closed();

    task.abort();

    open
}

#[tokio::test]
async fn connect_ties_the_inactivity_limit_to_the_connect_timeout() {
    let open = session_open_after_silence(
        async |endpoint| {
            SshClient::connect(endpoint, QUIET_TEST_CONNECT_TIMEOUT)
                .await
                .unwrap()
        },
        QUIET_TEST_SILENCE,
    )
    .await;

    assert!(!open, "a quiet session must hit the connect timeout");
}

#[tokio::test]
async fn connect_with_inactivity_timeout_keeps_a_quiet_session_open_longer() {
    let open = session_open_after_silence(
        async |endpoint| {
            SshClient::connect_with_inactivity_timeout(
                endpoint,
                QUIET_TEST_CONNECT_TIMEOUT,
                Some(Duration::from_secs(30)),
            )
            .await
            .unwrap()
        },
        QUIET_TEST_SILENCE,
    )
    .await;

    assert!(
        open,
        "the inactivity limit must be independent of the connect timeout"
    );
}

#[tokio::test]
async fn password_recovery_connection_outlives_the_apply_window_start() {
    let open = session_open_after_silence(
        async |endpoint| {
            SshClient::connect_for_password_recovery(
                endpoint,
                QUIET_TEST_CONNECT_TIMEOUT,
                Duration::from_secs(30),
            )
            .await
            .unwrap()
        },
        QUIET_TEST_SILENCE,
    )
    .await;

    assert!(open);
}

/// NVOS output after the replacement password is committed. The final line is
/// the apply confirmation RMS must wait for.
const NVOS_APPLY_OUTPUT: &str = "\r\napply\r\nverifying\r\nverified\r\nreadying\r\nreloaded\r\nchecking\r\napplied [rev_id: 1]\r\n";

/// What the fake NVOS prompt server does after the password is retyped.
#[derive(Clone, Copy, Debug)]
enum PasswordPromptScript {
    /// Stay silent for the delay, print the apply output, then close.
    ApplyAfterSilence(Duration),

    /// Print the apply output immediately and keep the channel open.
    ApplyThenStayOpen,

    /// Print the apply output, keep the channel open, and answer a typed
    /// `nv config save` with the given exit status.
    ApplyThenSave(u8),

    /// Close the channel without ever printing an apply confirmation.
    DisconnectAfterRetype,

    /// Never reply again.
    SilentForever,

    /// Close the channel after the first password, before the retype prompt.
    CloseBeforeRetype,

    /// Close the shell before the first prompt.
    CloseBeforePrompts,
}

/// Fake NVOS sshd that drives the expired-password prompt flow over a PTY.
struct PasswordPromptServer {
    script: PasswordPromptScript,
    received: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    submitted_lines: usize,
}

impl russh::server::Handler for PasswordPromptServer {
    type Error = russh::Error;

    async fn auth_password(
        &mut self,
        _user: &str,
        _password: &str,
    ) -> std::result::Result<russh::server::Auth, Self::Error> {
        Ok(russh::server::Auth::Accept)
    }

    async fn channel_open_session(
        &mut self,
        _channel: russh::Channel<russh::server::Msg>,
        reply: russh::server::ChannelOpenHandle,
        _session: &mut russh::server::Session,
    ) -> std::result::Result<(), Self::Error> {
        reply.accept().await;
        Ok(())
    }

    async fn pty_request(
        &mut self,
        channel: russh::ChannelId,
        _term: &str,
        _col_width: u32,
        _row_height: u32,
        _pix_width: u32,
        _pix_height: u32,
        _modes: &[(russh::Pty, u32)],
        session: &mut russh::server::Session,
    ) -> std::result::Result<(), Self::Error> {
        session.channel_success(channel)?;
        Ok(())
    }

    async fn shell_request(
        &mut self,
        channel: russh::ChannelId,
        session: &mut russh::server::Session,
    ) -> std::result::Result<(), Self::Error> {
        session.channel_success(channel)?;

        if matches!(self.script, PasswordPromptScript::CloseBeforePrompts) {
            session.close(channel)?;

            return Ok(());
        }

        session.data(
            channel,
            "WARNING: Your password has expired.\r\nYou must change your password now!\r\nNew password: ",
        )?;

        Ok(())
    }

    async fn data(
        &mut self,
        channel: russh::ChannelId,
        data: &[u8],
        session: &mut russh::server::Session,
    ) -> std::result::Result<(), Self::Error> {
        self.received.lock().unwrap().extend_from_slice(data);

        self.submitted_lines += data.iter().filter(|byte| **byte == b'\r').count();

        match self.submitted_lines {
            1 if matches!(self.script, PasswordPromptScript::CloseBeforeRetype) => {
                session.close(channel)?;
            }
            1 => session.data(channel, "\r\nRetype new password: ")?,
            3 if matches!(self.script, PasswordPromptScript::ApplyThenSave(_)) => {
                let PasswordPromptScript::ApplyThenSave(status) = self.script else {
                    unreachable!("guarded by the match arm");
                };

                // A PTY shell echoes the typed command, then prints its output.
                session.data(
                    channel,
                    format!(
                        "nv config save; echo RMS_CONFIG_SAVE_STATUS:$?\r\nsaved\r\nRMS_CONFIG_SAVE_STATUS:{status}\r\n"
                    ),
                )?;
            }
            2 => {
                let handle = session.handle();
                let script = self.script;

                tokio::spawn(async move {
                    match script {
                        PasswordPromptScript::ApplyAfterSilence(delay) => {
                            tokio::time::sleep(delay).await;
                            let _ = handle.data(channel, NVOS_APPLY_OUTPUT).await;
                            let _ = handle.close(channel).await;
                        }
                        PasswordPromptScript::ApplyThenStayOpen
                        | PasswordPromptScript::ApplyThenSave(_) => {
                            let _ = handle.data(channel, NVOS_APPLY_OUTPUT).await;
                        }
                        PasswordPromptScript::DisconnectAfterRetype => {
                            let _ = handle.close(channel).await;
                        }
                        PasswordPromptScript::SilentForever
                        | PasswordPromptScript::CloseBeforePrompts
                        | PasswordPromptScript::CloseBeforeRetype => {}
                    }
                });
            }
            _ => {}
        }

        Ok(())
    }
}

/// Everything a password-prompt test needs to drive and inspect the fake switch.
struct PasswordPromptFixture {
    port: u16,
    received: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    task: tokio::task::JoinHandle<()>,
}

impl PasswordPromptFixture {
    async fn start(script: PasswordPromptScript) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let received = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));

        let server = PasswordPromptServer {
            script,
            received: std::sync::Arc::clone(&received),
            submitted_lines: 0,
        };

        let config = russh::server::Config {
            keys: vec![russh::keys::ssh_key::private::Ed25519Keypair::from_seed(&[7; 32]).into()],
            ..Default::default()
        };

        let task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();

            let session = russh::server::run_stream(std::sync::Arc::new(config), socket, server)
                .await
                .unwrap();

            session.await.ok();
        });

        Self {
            port,
            received,
            task,
        }
    }

    fn endpoint(&self) -> SshEndpoint {
        SshEndpoint::new("127.0.0.1", "admin", "admin").with_port_for_test(self.port)
    }

    /// Bytes the switch received, with the password replaced for readability.
    fn received_text(&self) -> String {
        String::from_utf8_lossy(&self.received.lock().unwrap()).into_owned()
    }
}

impl Drop for PasswordPromptFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[tokio::test]
async fn password_change_survives_silence_longer_than_the_connect_timeout() {
    let fixture =
        PasswordPromptFixture::start(PasswordPromptScript::ApplyAfterSilence(QUIET_TEST_SILENCE))
            .await;

    // The connect timeout is shorter than the silent apply. Only the
    // apply window may end the session.
    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        QUIET_TEST_CONNECT_TIMEOUT,
        Duration::from_secs(10),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change("Newpass1!", Duration::from_secs(10))
        .await
        .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::Applied);

    // Exactly the two password lines: no Ctrl-C or other input was sent while
    // the commit was pending.
    assert_eq!(fixture.received_text(), "Newpass1!\rNewpass1!\r");
}

#[tokio::test]
async fn inactivity_disconnect_during_apply_is_not_reported_as_success() {
    let fixture =
        PasswordPromptFixture::start(PasswordPromptScript::ApplyAfterSilence(QUIET_TEST_SILENCE))
            .await;

    // A plain `connect` reuses the connect timeout as the inactivity limit, as
    // RMS did before the apply window existed. The transport drops the quiet
    // session mid-commit, which must read as "needs verification", not success.
    let client = SshClient::connect(fixture.endpoint(), QUIET_TEST_CONNECT_TIMEOUT)
        .await
        .unwrap();

    let outcome = client
        .complete_expired_password_change("Newpass1!", Duration::from_secs(10))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        super::PasswordChangeOutcome::DisconnectedAfterSubmission
    );
}

#[tokio::test]
async fn nvos_apply_confirmation_completes_without_channel_closure() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::ApplyThenStayOpen).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = tokio::time::timeout(
        Duration::from_secs(3),
        client.complete_expired_password_change("Newpass1!", Duration::from_secs(5)),
    )
    .await
    .expect("apply confirmation must end the flow without waiting for a close")
    .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::Applied);
}

#[tokio::test]
async fn disconnect_during_commit_requires_verification() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::DisconnectAfterRetype).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change("Newpass1!", Duration::from_secs(5))
        .await
        .unwrap();

    assert_eq!(
        outcome,
        super::PasswordChangeOutcome::DisconnectedAfterSubmission
    );
}

#[tokio::test]
async fn unconfirmed_apply_times_out_without_interrupting_the_prompt() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::SilentForever).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_millis(400),
    )
    .await
    .unwrap();

    let error = client
        .complete_expired_password_change("Newpass1!", Duration::from_millis(400))
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::Timeout);
    assert_eq!(fixture.received_text(), "Newpass1!\rNewpass1!\r");
}

#[tokio::test]
async fn close_between_the_prompts_fails_instead_of_requiring_verification() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::CloseBeforeRetype).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    // The replacement password was never confirmed at the retype prompt, so
    // this is a failure, not `DisconnectedAfterSubmission`.
    let error = client
        .complete_expired_password_change("Newpass1!", Duration::from_secs(5))
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::Internal);
    assert!(error.message.contains("closed before completion"));
    assert_eq!(fixture.received_text(), "Newpass1!\r");
}

#[tokio::test]
async fn close_before_the_password_is_submitted_fails() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::CloseBeforePrompts).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let error = client
        .complete_expired_password_change("Newpass1!", Duration::from_secs(5))
        .await
        .unwrap_err();

    assert_eq!(error.code, ErrorCode::Internal);
    assert!(error.message.contains("closed before completion"));
}

#[test]
fn nvos_apply_confirmation_is_recognized_only_with_the_revision_marker() {
    let transcript = format!("new password:\r\nretype new password:\r\n{NVOS_APPLY_OUTPUT}");

    assert!(super::password::has_nvos_apply_confirmation(
        &transcript.to_ascii_lowercase()
    ));

    // Intermediate apply stages are progress, not completion.
    assert!(!super::password::has_nvos_apply_confirmation(
        "apply\r\nverifying\r\nverified\r\nreadying\r\nreloaded\r\nchecking\r\n"
    ));
}

#[test]
fn config_save_status_is_read_only_from_a_completed_status_line() {
    // The shell's echo of the typed command is not a status.
    assert_eq!(
        super::password::parse_config_save_status(
            "nv config save; echo RMS_CONFIG_SAVE_STATUS:$?\r\n"
        ),
        None
    );

    assert_eq!(
        super::password::parse_config_save_status(
            "nv config save; echo RMS_CONFIG_SAVE_STATUS:$?\r\nsaved\r\nRMS_CONFIG_SAVE_STATUS:0\r\n"
        ),
        Some(0)
    );

    assert_eq!(
        super::password::parse_config_save_status("RMS_CONFIG_SAVE_STATUS:127\r"),
        Some(127)
    );

    // A status cut off by a message boundary may still gain digits.
    assert_eq!(
        super::password::parse_config_save_status("RMS_CONFIG_SAVE_STATUS:1"),
        None
    );
}

#[tokio::test]
async fn password_change_saves_the_config_in_the_same_session() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::ApplyThenSave(0)).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change_and_save(
            "Newpass1!",
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::AppliedAndSaved);

    // The save is typed only after both password lines, in the same session.
    assert_eq!(
        fixture.received_text(),
        "Newpass1!\rNewpass1!\rnv config save; echo RMS_CONFIG_SAVE_STATUS:$?\r"
    );
}

#[tokio::test]
async fn failed_in_session_save_is_reported_as_applied_only() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::ApplyThenSave(1)).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change_and_save(
            "Newpass1!",
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::Applied);
}

#[tokio::test]
async fn unanswered_in_session_save_times_out_as_applied_only() {
    // The fake shell stays open but never answers the save command.
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::ApplyThenStayOpen).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change_and_save(
            "Newpass1!",
            Duration::from_secs(5),
            Duration::from_millis(300),
        )
        .await
        .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::Applied);
}

#[tokio::test]
async fn session_closed_after_apply_falls_back_to_applied_only() {
    // The fake prints the apply output and closes the channel at once.
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::ApplyAfterSilence(
        Duration::from_millis(50),
    ))
    .await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change_and_save(
            "Newpass1!",
            Duration::from_secs(5),
            Duration::from_secs(5),
        )
        .await
        .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::Applied);
}

#[tokio::test]
async fn plain_password_change_never_types_a_save_command() {
    let fixture = PasswordPromptFixture::start(PasswordPromptScript::ApplyThenSave(0)).await;

    let client = SshClient::connect_for_password_recovery(
        fixture.endpoint(),
        Duration::from_secs(5),
        Duration::from_secs(5),
    )
    .await
    .unwrap();

    let outcome = client
        .complete_expired_password_change("Newpass1!", Duration::from_secs(5))
        .await
        .unwrap();

    assert_eq!(outcome, super::PasswordChangeOutcome::Applied);
    assert_eq!(fixture.received_text(), "Newpass1!\rNewpass1!\r");
}
