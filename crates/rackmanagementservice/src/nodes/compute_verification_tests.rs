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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use tokio_rustls::TlsAcceptor;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use super::NodeInstance;
use crate::config::hardware_profiles::HardwareProfileCatalog;
use crate::domain::node::{
    ExpectedInventoryPolicy, FirmwareTarget, Node, NodeRuntimeConfig, NodeType,
};
use crate::domain::rack::{EndpointCredentials, NodeConfig};

const INVENTORY: &str = "/redfish/v1/UpdateService/FirmwareInventory";
const COMPUTE_TYPES: [NodeType; 8] = [
    NodeType::ComputeGb200Nvidia,
    NodeType::ComputeGb200Wiwynn,
    NodeType::ComputeGb200Dell,
    NodeType::ComputeGb300Nvidia,
    NodeType::ComputeGb300Lenovo,
    NodeType::ComputeGb300Supermicro,
    NodeType::ComputeVrnvl72Nvidia,
    NodeType::ComputeLp30Nvidia,
];

/// Terminate TLS for real node requests, forwarding HTTP to wiremock.
pub(super) struct HttpsInventory {
    pub(super) server: MockServer,
    pub(super) port: u16,
    proxy: JoinHandle<()>,
}

impl HttpsInventory {
    pub(super) async fn start() -> Self {
        let server = MockServer::start().await;
        let upstream = *server.address();
        let _ = rustls::crypto::ring::default_provider().install_default();
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()).into(),
            )
            .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let proxy = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.unwrap();
                        let acceptor = acceptor.clone();
                        connections.spawn(async move {
                            let mut stream = acceptor.accept(stream).await.unwrap();
                            let mut upstream = TcpStream::connect(upstream).await.unwrap();
                            let _ = tokio::io::copy_bidirectional(&mut stream, &mut upstream).await;
                        });
                    }
                    Some(result) = connections.join_next() => result.unwrap(),
                }
            }
        });
        Self {
            server,
            port,
            proxy,
        }
    }
}

impl Drop for HttpsInventory {
    fn drop(&mut self) {
        self.proxy.abort();
    }
}

#[tokio::test]
async fn compute_reset_public_api_preserves_scoped_actions_and_manager_readiness() {
    use nvfwupd::compute_power::{ComputePowerPaths, ComputeResetResource};
    use nvfwupd::compute_timing::ComputeFirmwareTiming;
    use nvfwupd::workflow::{ActivationCommand, ActivationMode, ActivationRequest, TargetConfig};
    use nvfwupd::workflow_api::WorkflowContext;
    use redfish_client::ResetType;

    for resource in [ComputeResetResource::System, ComputeResetResource::Manager] {
        let fixture = HttpsInventory::start().await;

        let state_path = match resource {
            ComputeResetResource::System => "/redfish/v1/Systems/Compute",
            ComputeResetResource::Manager => "/redfish/v1/Managers/Controller",
        };

        let reset_type = match resource {
            ComputeResetResource::System => ResetType::PowerCycle,
            ComputeResetResource::Manager => ResetType::ForceRestart,
        };

        let resource_body = match resource {
            ComputeResetResource::System => json!({"PowerState": "On"}),
            ComputeResetResource::Manager => json!({"Id": "Controller"}),
        };

        let readiness_reads = AtomicUsize::new(0);

        let context = WorkflowContext::new()
            .with_compute_timing(ComputeFirmwareTiming {
                power_on_attempts: 2,
                power_on_interval: Duration::ZERO,
                bmc_recovery_attempts: 2,
                bmc_recovery_interval: Duration::ZERO,
                ..ComputeFirmwareTiming::default()
            })
            .with_compute_reset(
                resource,
                reset_type,
                ComputePowerPaths {
                    system_state_path: Some(state_path.into()),
                    system_reset_path: Some("/configured-reset".into()),
                    bmc_ready_path: Some("/redfish/v1".into()),
                    ..ComputePowerPaths::default()
                },
            );

        Mock::given(method("GET"))
            .and(path(state_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(resource_body))
            .expect(if resource == ComputeResetResource::Manager {
                3
            } else {
                2
            })
            .mount(&fixture.server)
            .await;

        Mock::given(method("POST"))
            .and(path("/configured-reset"))
            .and(wiremock::matchers::body_json(
                json!({"ResetType": reset_type}),
            ))
            .respond_with(if resource == ComputeResetResource::System {
                ResponseTemplate::new(202)
                    .insert_header("Location", "/task-monitor")
                    .set_body_json(
                        json!({"@odata.id": "/task", "@odata.type": "#Task.v1_7_4.Task"}),
                    )
            } else {
                ResponseTemplate::new(202).insert_header("Location", "/task")
            })
            .expect(1)
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/task-monitor"))
            .respond_with(ResponseTemplate::new(204))
            .expect(0)
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/task"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"TaskState": "Completed", "TaskStatus": "OK"})),
            )
            .expect(1)
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/redfish/v1"))
            .respond_with(move |_: &wiremock::Request| {
                let status = if readiness_reads.fetch_add(1, Ordering::SeqCst) == 0 {
                    503
                } else {
                    200
                };

                ResponseTemplate::new(status).set_body_json(json!({}))
            })
            .expect(if resource == ComputeResetResource::Manager {
                2
            } else {
                0
            })
            .mount(&fixture.server)
            .await;

        let target = TargetConfig {
            ip: "127.0.0.1".into(),
            username: "test-user".into(),
            password: "test-password".into(),
            session_token: None,
            port: Some(fixture.port),
            server_type: nvfwupd::workflow::ServerType::DGX,
            verify_tls: false,
            allow_http: false,
            ssh_known_hosts: None,
            ssh_host_key_mode: nvfwupd::workflow::SshHostKeyMode::TrustOnFirstUse,
        };

        let summary = context
            .activate_firmware(
                target,
                ActivationRequest {
                    mode: ActivationMode::SingleCommand(ActivationCommand::PowerCycle),
                    cancellation: None,
                },
            )
            .await
            .unwrap();

        let recovery = &summary.details["recovery"];

        assert_eq!(recovery["endpoint"], state_path, "{resource:?}");
        assert_eq!(recovery["task_completed"], true, "{resource:?}");
        assert_eq!(recovery["reset_task"], "/task", "{resource:?}");
        assert!(recovery.get("reset_observed").is_none(), "{resource:?}");
    }
}

#[tokio::test]
async fn compute_reset_public_api_rejects_redirects_without_following_or_polling() {
    use nvfwupd::{
        compute_power::{ComputePowerPaths, ComputeResetResource},
        workflow::{
            ActivationCommand, ActivationMode, ActivationRequest, NvFwUpdError, ServerType,
            SshHostKeyMode, TargetConfig,
        },
        workflow_api::WorkflowContext,
    };

    for status in [307, 308] {
        let fixture = HttpsInventory::start().await;

        let context = WorkflowContext::new().with_compute_reset(
            ComputeResetResource::System,
            redfish_client::ResetType::PowerCycle,
            ComputePowerPaths {
                system_state_path: Some("/resource".into()),
                ..ComputePowerPaths::default()
            },
        );

        let target = TargetConfig {
            ip: "127.0.0.1".into(),
            username: "test-user".into(),
            password: "test-password".into(),
            session_token: None,
            port: Some(fixture.port),
            server_type: ServerType::DGX,
            verify_tls: false,
            allow_http: false,
            ssh_known_hosts: None,
            ssh_host_key_mode: SshHostKeyMode::TrustOnFirstUse,
        };

        Mock::given(method("GET"))
            .and(path("/resource"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "PowerState": "On",
                "Actions": {"#ComputerSystem.Reset": {"target": "/reset"}},
            })))
            .expect(1)
            .mount(&fixture.server)
            .await;

        Mock::given(method("POST"))
            .and(path("/reset"))
            .and(wiremock::matchers::body_json(
                json!({"ResetType": "PowerCycle"}),
            ))
            .respond_with(
                ResponseTemplate::new(status)
                    .insert_header("Location", "/redirected-reset")
                    .set_body_json(
                        json!({"@odata.id": "/task", "@odata.type": "#Task.v1_7_4.Task"}),
                    ),
            )
            .expect(1)
            .mount(&fixture.server)
            .await;

        let result = context
            .activate_firmware(
                target,
                ActivationRequest {
                    mode: ActivationMode::SingleCommand(ActivationCommand::PowerCycle),
                    cancellation: None,
                },
            )
            .await;

        assert!(
            matches!(result, Err(NvFwUpdError::Message(ref message))
            if message.contains(&format!("HTTP {status}"))),
            "{status}: {result:?}"
        );

        assert_eq!(
            fixture.server.received_requests().await.unwrap().len(),
            2,
            "a redirect must not cause another reset or Task poll"
        );
    }
}

#[tokio::test]
async fn dell_package_verification_excludes_pending_inventory_before_aggregation() {
    use crate::domain::firmware_target::{FirmwareDestination, FirmwareTargetResolution};

    const GPU: &str = "HGX_FW_GPU_0";
    const GPU_CHASSIS: &str = "/redfish/v1/Chassis/GPU_0";

    let fixture = HttpsInventory::start().await;

    Mock::given(method("GET"))
        .and(path(INVENTORY))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Members": [
                {"@odata.id": format!("{INVENTORY}/FW_TEST")},
                {"@odata.id": format!("{INVENTORY}/FW_REQUIRED")},
                {"@odata.id": format!("{INVENTORY}/{GPU}")},
            ],
            "Oem": {"Nvidia": {"FirmwareInventory": [{
                "Name": "FW_TEST",
                "DataSourceUri": format!("https://127.0.0.1:{}{INVENTORY}/FW_TEST", fixture.port),
                "Version": "0.9",
            }]}}
        })))
        .mount(&fixture.server)
        .await;

    for name in ["FW_TEST", "FW_REQUIRED"] {
        Mock::given(method("GET"))
            .and(path(format!("{INVENTORY}/{name}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "@odata.id": format!("{INVENTORY}/{name}"),
                "Id": name, "Version": "0.9", "Updateable": true,
            })))
            .mount(&fixture.server)
            .await;
    }

    Mock::given(method("GET"))
        .and(path(format!("{INVENTORY}/{GPU}")))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Id": GPU, "Version": "0.9", "Updateable": true,
            "RelatedItem": [{"@odata.id": GPU_CHASSIS}]
        })))
        .mount(&fixture.server)
        .await;

    Mock::given(method("GET"))
        .and(path(GPU_CHASSIS))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"SKU": "0x001"})))
        .mount(&fixture.server)
        .await;

    let pending_package = firmware_package(b"FW_TEST");
    let active_package = firmware_package(b"FW_REQUIRED");

    let mut pending_artifact = FirmwareTarget {
        component: "HMC".into(),
        firmware_file: pending_package.path().to_string_lossy().into_owned(),
        resolution: Some(FirmwareTargetResolution {
            profile_target_id: "hmc".into(),
            destination: FirmwareDestination::DriverDefault,
            post_activation_excluded_inventory: Arc::default(),
            update_parameters: None,
            oem_parameters: None,
        }),
        ..Default::default()
    };

    let node = compute_node(NodeType::ComputeGb200Dell, fixture.port, false);

    let original = node
        .verify_firmware_package_versions(std::slice::from_ref(&pending_artifact))
        .await
        .unwrap();

    assert!(!original.matched);

    assert_eq!(
        original.details["checks"][0]["mismatches"][0]["name"],
        "FW_TEST"
    );

    pending_artifact
        .resolution
        .as_mut()
        .unwrap()
        .post_activation_excluded_inventory = Arc::from([
        format!("{INVENTORY}/FW_TEST").parse().unwrap(),
        format!("{INVENTORY}/{GPU}").parse().unwrap(),
    ]);

    let pending_only = node
        .verify_firmware_package_versions(std::slice::from_ref(&pending_artifact))
        .await
        .unwrap();

    assert!(pending_only.matched);
    assert_eq!(pending_only.details["status"], "unverified");
    assert_eq!(pending_only.details["checks"][0]["mismatches"], json!([]));

    let absent_package = firmware_package(b"FW_ABSENT");

    let absent = FirmwareTarget {
        firmware_file: absent_package.path().to_string_lossy().into_owned(),
        ..pending_artifact.clone()
    };

    let unrelated = node
        .verify_firmware_package_versions(&[pending_artifact.clone(), absent])
        .await
        .unwrap();

    assert!(!unrelated.matched);
    assert_eq!(unrelated.details["checks"][0]["status"], "unverified");

    let chassis_reads = |requests: Vec<wiremock::Request>| {
        requests
            .iter()
            .filter(|request| request.url.path() == GPU_CHASSIS)
            .count()
    };

    let before = chassis_reads(fixture.server.received_requests().await.unwrap());

    assert!(before > 0);

    let active = FirmwareTarget {
        component: "HMC".into(),
        firmware_file: active_package.path().to_string_lossy().into_owned(),
        ..pending_artifact.clone()
    };

    let mixed = node
        .verify_firmware_package_versions(&[pending_artifact, active])
        .await
        .unwrap();

    assert!(!mixed.matched);

    assert_eq!(
        mixed.details["checks"][0]["mismatches"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    assert_eq!(
        mixed.details["checks"][0]["mismatches"][0]["name"],
        "FW_REQUIRED"
    );

    assert_eq!(
        chassis_reads(fixture.server.received_requests().await.unwrap()),
        before
    );
}

#[tokio::test]
async fn package_verification_exclusions_preserve_active_results_across_compute_wrappers() {
    use crate::domain::firmware_target::{FirmwareDestination, FirmwareTargetResolution};

    let fixture = HttpsInventory::start().await;
    let ambiguous_path = format!("https://other.example{INVENTORY}/FW_TEST");

    Mock::given(method("GET"))
        .and(path(INVENTORY))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Members": [
                {"@odata.id": format!("{INVENTORY}/FW_TEST")},
                {"@odata.id": format!("{INVENTORY}/FW_REQUIRED")},
                {"@odata.id": format!("{INVENTORY}/FW_OUTDATED")},
            ],
            // A cross-origin URI for the pending member cannot be confirmed as pending.
            "Oem": {"Nvidia": {"FirmwareInventory": [{
                "DataSourceUri": ambiguous_path, "Id": "FW_TEST", "Version": "0.9",
            }]}},
        })))
        .mount(&fixture.server)
        .await;

    for (name, version) in [
        ("FW_TEST", "0.9"),
        ("FW_REQUIRED", "1.0"),
        ("FW_OUTDATED", "0.9"),
    ] {
        Mock::given(method("GET"))
            .and(path(format!("{INVENTORY}/{name}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "Id": name, "Version": version, "Updateable": true,
            })))
            .mount(&fixture.server)
            .await;
    }

    let pending_path = format!("{INVENTORY}/FW_TEST");
    let pending_package = firmware_package(b"FW_TEST");

    for (active_name, matched, status) in [
        ("FW_REQUIRED", true, "matched"),
        ("FW_OUTDATED", false, "mismatched"),
    ] {
        let package = firmware_package(active_name.as_bytes());
        let active_path = format!("{INVENTORY}/{active_name}");

        let target = FirmwareTarget {
            component: "HMC".into(),
            firmware_file: package.path().to_string_lossy().into_owned(),
            resolution: Some(FirmwareTargetResolution {
                profile_target_id: "hmc".into(),
                destination: FirmwareDestination::DriverDefault,
                post_activation_excluded_inventory: Arc::from([pending_path.parse().unwrap()]),
                update_parameters: None,
                oem_parameters: None,
            }),
            ..Default::default()
        };

        let pending = FirmwareTarget {
            firmware_file: pending_package.path().to_string_lossy().into_owned(),
            ..target.clone()
        };

        for node_type in [
            NodeType::ComputeGb200Nvidia,
            NodeType::ComputeGb300Nvidia,
            NodeType::ComputeVrnvl72Nvidia,
            NodeType::ComputeLp30Nvidia,
        ] {
            let node = compute_node(node_type, fixture.port, false);

            let summary = node
                .verify_firmware_package_versions(&[pending.clone(), target.clone()])
                .await
                .unwrap();

            assert_eq!(summary.matched, matched, "{node_type:?}: {summary:?}");
            assert_eq!(summary.details["all_targets_matched"], false);
            assert_eq!(summary.details["comparable_components"], 1);

            assert_eq!(
                summary.details["mismatches"].as_array().unwrap().len(),
                usize::from(!matched)
            );

            let components = summary.details["components"].as_array().unwrap();

            assert!(
                components
                    .iter()
                    .all(|row| row["inventory_path"] != pending_path)
            );

            assert!(
                components
                    .iter()
                    .any(|row| { row["inventory_path"] == active_path && row["status"] == status })
            );

            assert!(components.iter().any(|row| {
                row["inventory_path"] == ambiguous_path.as_str() && row["status"] == "unverified"
            }));

            assert!(summary.details["verification_deferred"].is_null());
        }

        // Without active evidence, only a confirmed pending member may defer the gap.
        let node = compute_node(NodeType::ComputeGb200Nvidia, fixture.port, false);

        let summary = node
            .verify_firmware_package_versions(std::slice::from_ref(&pending))
            .await
            .unwrap();

        assert_eq!(summary.details["status"], "unverified", "{summary:?}");
        assert!(summary.details["verification_deferred"].is_null());
    }
}

#[tokio::test]
async fn pending_fungible_verification_requires_identity_evidence_for_deferral() {
    use crate::domain::firmware_target::{FirmwareDestination, FirmwareTargetResolution};

    const CPLD: &str = "/redfish/v1/UpdateService/FirmwareInventory/FW_CPLD_0";
    const CHASSIS: &str = "/redfish/v1/Chassis/CPLD_0";

    // An active CPLD at a cross-origin URI whose chassis identity cannot be read.
    let unresolved_active = json!([{
        "DataSourceUri": format!("https://other.example{INVENTORY}/FW_CPLD_1"),
        "Id": "FW_CPLD_1", "Version": "0.9",
    }]);

    let (matching, missing, none) = (json!({"Model": "TestBoard"}), json!({}), json!([]));

    for (case, suffix, status, identity, active, covered) in [
        ("matching identity", "", 200, &matching, &none, true),
        (
            "matching identity with trailing slash",
            "/",
            200,
            &matching,
            &none,
            true,
        ),
        ("missing identity", "", 200, &missing, &none, false),
        ("unavailable chassis", "", 503, &missing, &none, false),
        (
            "active identity unavailable",
            "",
            200,
            &matching,
            &unresolved_active,
            false,
        ),
    ] {
        let fixture = HttpsInventory::start().await;
        let inventory_uri = format!("{CPLD}{suffix}");

        Mock::given(method("GET"))
            .and(path(INVENTORY))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "Members": [{"@odata.id": inventory_uri}],
                "Oem": {"Nvidia": {"FirmwareInventory": active}},
            })))
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path(inventory_uri))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "Id": "FW_CPLD_0", "Version": "0.9", "Updateable": true,
            })))
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path(CHASSIS))
            .respond_with(ResponseTemplate::new(status).set_body_json(identity))
            // Missing active evidence settles the result before the pending probe.
            .expect(u64::from(active == &none))
            .mount(&fixture.server)
            .await;

        let package = firmware_package(b"CPLD:TestBoard");

        let target = FirmwareTarget {
            component: "HMC".into(),
            firmware_file: package.path().to_string_lossy().into_owned(),
            resolution: Some(FirmwareTargetResolution {
                profile_target_id: "hmc".into(),
                destination: FirmwareDestination::DriverDefault,
                post_activation_excluded_inventory: Arc::from([CPLD.parse().unwrap()]),
                update_parameters: None,
                oem_parameters: None,
            }),
            ..Default::default()
        };

        let node = compute_node(NodeType::ComputeGb200Nvidia, fixture.port, false);

        let summary = node
            .verify_firmware_package_versions(std::slice::from_ref(&target))
            .await
            .unwrap();

        // Only identity evidence that the package covers the pending member defers the gap.
        assert!(summary.matched, "{case}: {summary:?}");
        assert_eq!(summary.details["status"], "unverified");
        assert_eq!(summary.details["all_targets_matched"], false);
        assert_eq!(summary.details["comparable_components"], 0);
        assert_eq!(summary.details["mismatches"], json!([]));
        assert_eq!(summary.details["package_parse_errors"], json!([]));

        assert_eq!(
            summary.details["components"].as_array().map(Vec::len),
            active.as_array().map(Vec::len),
            "{case}"
        );

        assert_eq!(
            summary.details["verification_deferred"].as_bool(),
            covered.then_some(true),
            "{case}: {summary:?}"
        );

        fixture.server.verify().await;
    }
}

#[tokio::test]
async fn package_verification_reports_explicit_targets_deferred_for_pending_activation() {
    use crate::domain::firmware_target::{FirmwareDestination, FirmwareTargetResolution};

    const DEFERRED_REASON: &str = "version verification deferred until the component is activated";

    let fixture = HttpsInventory::start().await;

    Mock::given(method("GET"))
        .and(path(INVENTORY))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "Members": [
                {"@odata.id": format!("{INVENTORY}/FW_TEST")},
                {"@odata.id": format!("{INVENTORY}/FW_REQUIRED")},
            ],
        })))
        .mount(&fixture.server)
        .await;

    // FW_TEST reports the version installed before its pending activation.
    for (name, version) in [("FW_TEST", "0.9"), ("FW_REQUIRED", "1.0")] {
        Mock::given(method("GET"))
            .and(path(format!("{INVENTORY}/{name}")))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "@odata.id": format!("{INVENTORY}/{name}"),
                "Id": name, "Version": version, "Updateable": true,
            })))
            .mount(&fixture.server)
            .await;
    }

    let pending_path = format!("{INVENTORY}/FW_TEST");
    let active_path = format!("{INVENTORY}/FW_REQUIRED");

    let target = |package: &tempfile::NamedTempFile, paths: &[&String]| FirmwareTarget {
        component: "HMC".into(),
        firmware_file: package.path().to_string_lossy().into_owned(),
        resolution: Some(FirmwareTargetResolution {
            profile_target_id: "hmc".into(),
            destination: FirmwareDestination::Multipart(
                paths.iter().map(|path| path.parse().unwrap()).collect(),
            ),
            post_activation_excluded_inventory: Arc::from([pending_path.parse().unwrap()]),
            update_parameters: None,
            oem_parameters: None,
        }),
        ..Default::default()
    };

    let deferred_row = |summary: &crate::domain::node::FirmwareVersionCheckSummary| {
        summary.details["components"]
            .as_array()
            .unwrap()
            .iter()
            .find(|component| component["inventory_path"] == pending_path.as_str())
            .cloned()
            .unwrap_or_else(|| panic!("no deferred row: {summary:?}"))
    };

    let node = compute_node(NodeType::ComputeGb200Nvidia, fixture.port, false);

    // One package with an active and a deferred explicit target keeps the
    // active comparison and reports the deferred target.
    let active_package = firmware_package(b"FW_REQUIRED");

    let mixed = node
        .verify_firmware_package_versions(&[target(
            &active_package,
            &[&pending_path, &active_path],
        )])
        .await
        .unwrap();

    assert!(mixed.matched, "{mixed:?}");
    assert_eq!(mixed.details["status"], "matched");
    assert_eq!(mixed.details["all_targets_matched"], false);
    assert_eq!(mixed.details["mismatches"], json!([]));
    assert_eq!(mixed.details["comparable_components"], 1);
    assert!(mixed.details["verification_deferred"].is_null());

    let row = deferred_row(&mixed);

    assert_eq!(row["status"], "unverified");
    assert_eq!(row["reason"], DEFERRED_REASON);

    assert!(
        mixed.details["components"]
            .as_array()
            .unwrap()
            .iter()
            .any(|component| {
                component["inventory_path"] == active_path.as_str()
                    && component["status"] == "matched"
            })
    );

    // A package-wide selector for the same image keeps the excluded explicit target.
    let package_wide = node
        .verify_firmware_package_versions(&[
            target(&active_package, &[]),
            target(&active_package, &[&pending_path]),
        ])
        .await
        .unwrap();

    assert!(package_wide.matched, "{package_wide:?}");
    assert_eq!(package_wide.details["status"], "matched");
    assert_eq!(package_wide.details["all_targets_matched"], false);
    assert_eq!(deferred_row(&package_wide)["reason"], DEFERRED_REASON);

    // A package whose only explicit target is deferred carries the marker.
    let pending_package = firmware_package(b"FW_TEST");

    // An active target missing a package version is not waiting on activation.
    let unverified = node
        .verify_firmware_package_versions(&[target(
            &pending_package,
            &[&pending_path, &active_path],
        )])
        .await
        .unwrap();

    assert!(unverified.matched, "{unverified:?}");
    assert_eq!(unverified.details["status"], "unverified");
    assert_eq!(unverified.details["all_targets_matched"], false);
    assert!(unverified.details["verification_deferred"].is_null());

    assert!(
        unverified.details["components"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| {
                row["inventory_path"] == active_path.as_str() && row["status"] == "unverified"
            })
    );

    let deferred = node
        .verify_firmware_package_versions(&[target(&pending_package, &[&pending_path])])
        .await
        .unwrap();

    assert!(deferred.matched, "{deferred:?}");
    assert_eq!(deferred.details["status"], "unverified");
    assert_eq!(deferred.details["all_targets_matched"], false);
    assert_eq!(deferred.details["verification_deferred"], true);
    assert_eq!(deferred_row(&deferred)["reason"], DEFERRED_REASON);

    // Activation cannot repair a package that failed to parse.
    let unparseable = tempfile::Builder::new()
        .suffix(".fwpkg")
        .tempfile()
        .unwrap();

    std::fs::write(unparseable.path(), [0u8; 64]).unwrap();

    let parse_failure = node
        .verify_firmware_package_versions(&[
            target(&pending_package, &[&pending_path]),
            target(&unparseable, &[&pending_path]),
        ])
        .await
        .unwrap();

    assert_eq!(parse_failure.details["status"], "unverified");
    assert!(parse_failure.details["package_parse_errors"][0].is_object());
    assert!(parse_failure.details["verification_deferred"].is_null());
}

async fn mount_compute_reset_discovery(
    server: &MockServer,
    collection: &str,
    collection_path: &str,
    schema: &str,
    member_path: &str,
) {
    Mock::given(method("GET"))
        .and(path("/redfish/v1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "@odata.id": "/redfish/v1", "Id": "RootService", "Name": "Root Service", "Links": {},
            collection: {"@odata.id": collection_path},
        })))
        .expect(1)
        .mount(server)
        .await;

    Mock::given(method("GET"))
        .and(path(collection_path))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "@odata.id": collection_path, "Name": collection,
            "@odata.type": format!("#{schema}Collection.{schema}Collection"),
            "Members": [{"@odata.id": member_path}],
        })))
        .expect(1)
        .mount(server)
        .await;
}

#[tokio::test]
async fn compute_component_activation_resolves_configured_and_discovered_reset_resources() {
    use crate::domain::node::{
        FirmwareActivationMode, FirmwareActivationRequest, FirmwareResetResource,
    };

    use FirmwareResetResource::{Manager, System};

    // Exercise shared activation through each wrapper, with configured and discovered paths.
    // Lenovo and Dell delegate to an inner node and must keep the requested resource.
    for (node_type, resource, discover_paths) in [
        (NodeType::ComputeGb200Nvidia, System, true),
        (NodeType::ComputeGb200Dell, Manager, true),
        (NodeType::ComputeGb300Lenovo, System, false),
        (NodeType::ComputeGb300Nvidia, System, false),
        (NodeType::ComputeGb300Nvidia, Manager, false),
        (NodeType::ComputeVrnvl72Nvidia, Manager, true),
        (NodeType::ComputeLp30Nvidia, System, true),
        (NodeType::ComputeLp30Nvidia, Manager, false),
    ] {
        let fixture = HttpsInventory::start().await;
        let catalog = HardwareProfileCatalog::built_in().unwrap();
        let mut runtime = catalog.runtime_config_for_request(node_type).unwrap();
        let NodeRuntimeConfig::RedfishNvfwupdCompute(compute) = &mut runtime;
        compute.bmc_manager_id = "Controller".into();
        compute.computer_system_id = "System_0".into();
        compute.power_paths.system_state_path = (!discover_paths
            || resource == FirmwareResetResource::Manager)
            .then(|| "/redfish/v1/Systems/CustomHost".parse().unwrap());

        compute.power_paths.system_reset_path =
            compute.power_paths.system_state_path.as_ref().map(|_| {
                "/redfish/v1/Systems/CustomHost/Actions/ComputerSystem.Reset"
                    .parse()
                    .unwrap()
            });

        compute.power_paths.bmc_reset_path = (!discover_paths).then(|| {
            "/redfish/v1/Managers/Controller/Actions/Manager.Reset"
                .parse()
                .unwrap()
        });

        compute.power_paths.bmc_ready_path = Some("/redfish/v1/Ready".parse().unwrap());
        compute.firmware_timing.power_on_attempts = 1;
        compute.firmware_timing.power_on_interval = Duration::ZERO;
        compute.firmware_timing.bmc_recovery_attempts = 1;
        compute.firmware_timing.bmc_recovery_interval = Duration::ZERO;

        let mut config = NodeConfig::new("compute", node_type, "127.0.0.1");
        let endpoint = config.bmc_endpoint.as_mut().unwrap();
        endpoint.endpoint.port = fixture.port;
        endpoint.dangerously_accept_invalid_certs = true;

        endpoint.credentials = Some(EndpointCredentials::UserPass {
            username: "test-user".into(),
            password: "test-password".into(),
        });

        config.runtime_config = Some(runtime);
        let node = NodeInstance::from_config(&config, "rack").unwrap();

        let (collection, resource_id, schema, reset_type, configured_state_path) = match resource {
            FirmwareResetResource::System => (
                "Systems",
                "System_0",
                "ComputerSystem",
                "PowerCycle",
                "/redfish/v1/Systems/CustomHost",
            ),
            FirmwareResetResource::Manager => (
                "Managers",
                "Controller",
                "Manager",
                "ForceRestart",
                "/redfish/v1/Managers/Controller",
            ),
        };

        let collection_path = format!("/redfish/v1/Oem/Nvidia/{collection}");
        let member_path = format!("{collection_path}/primary");

        let state_path = if discover_paths {
            &member_path
        } else {
            configured_state_path
        };

        let reset_path = format!("{state_path}/Actions/{schema}.Reset");

        if discover_paths {
            mount_compute_reset_discovery(
                &fixture.server,
                collection,
                &collection_path,
                schema,
                state_path,
            )
            .await;
        }

        let discovered_state = discover_paths || resource == FirmwareResetResource::Manager;

        Mock::given(method("GET"))
            .and(path(state_path))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "@odata.id": state_path, "Id": resource_id, "Name": schema,
                "PowerState": "On", "Actions": if resource == FirmwareResetResource::Manager && !discover_paths {
                    json!({})
                } else {
                    json!({format!("#{schema}.Reset"): {"target": &reset_path}})
                },
            })))
            .expect(if discovered_state { 3 } else { 2 })
            .mount(&fixture.server)
            .await;

        Mock::given(method("POST"))
            .and(path(&reset_path))
            .and(wiremock::matchers::body_json(
                json!({"ResetType": reset_type}),
            ))
            .respond_with(
                ResponseTemplate::new(202)
                    .insert_header("Location", "/redfish/v1/TaskService/Tasks/Reset"),
            )
            .expect(1)
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/redfish/v1/TaskService/Tasks/Reset"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"TaskState":"Completed", "TaskStatus":"OK"})),
            )
            .expect(1)
            .mount(&fixture.server)
            .await;

        Mock::given(method("GET"))
            .and(path("/redfish/v1/Ready"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(if resource == FirmwareResetResource::Manager {
                1
            } else {
                0
            })
            .mount(&fixture.server)
            .await;

        let summary = node
            .activate_firmware_with(FirmwareActivationRequest {
                mode: FirmwareActivationMode::ResourceReset(resource),
                cancellation: None,
            })
            .await
            .unwrap_or_else(|error| panic!("{node_type:?}/{resource:?}: {error}"));

        assert_eq!(
            summary.details["recovery"]["endpoint"], state_path,
            "{node_type:?}/{resource:?}"
        );

        assert_eq!(
            summary.details["recovery"]["task_completed"], true,
            "{node_type:?}/{resource:?}"
        );

        fixture.server.verify().await;
    }
}

#[tokio::test]
async fn compute_resource_reset_fails_as_cancelled_before_any_resource_request() {
    use crate::domain::node::{
        FirmwareActivationMode, FirmwareActivationRequest, FirmwareResetResource,
    };
    use crate::utilities::error::ErrorCode;

    use tokio_util::sync::CancellationToken;

    // A configured System path skips discovery, so it must not depend on discovery to cancel.
    for (resource, state_path) in [
        (FirmwareResetResource::System, None),
        (
            FirmwareResetResource::System,
            Some("/redfish/v1/Systems/CustomHost"),
        ),
        (FirmwareResetResource::Manager, None),
    ] {
        let fixture = HttpsInventory::start().await;
        let catalog = HardwareProfileCatalog::built_in().unwrap();

        let mut runtime = catalog
            .runtime_config_for_request(NodeType::ComputeGb300Nvidia)
            .unwrap();

        let NodeRuntimeConfig::RedfishNvfwupdCompute(compute) = &mut runtime;
        compute.power_paths.system_state_path = state_path.map(|path| path.parse().unwrap());

        let mut config = NodeConfig::new("compute", NodeType::ComputeGb300Nvidia, "127.0.0.1");
        let endpoint = config.bmc_endpoint.as_mut().unwrap();
        endpoint.endpoint.port = fixture.port;
        endpoint.dangerously_accept_invalid_certs = true;

        endpoint.credentials = Some(EndpointCredentials::UserPass {
            username: "test-user".into(),
            password: "test-password".into(),
        });

        config.runtime_config = Some(runtime);
        let node = NodeInstance::from_config(&config, "rack").unwrap();

        let cancellation = CancellationToken::new();
        cancellation.cancel();

        let error = node
            .activate_firmware_with(FirmwareActivationRequest {
                mode: FirmwareActivationMode::ResourceReset(resource),
                cancellation: Some(cancellation),
            })
            .await
            .unwrap_err();

        assert_eq!(
            error.code,
            ErrorCode::Cancelled,
            "{resource:?}/{state_path:?}"
        );

        assert!(fixture.server.received_requests().await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn compute_reset_reads_do_not_follow_redirects() {
    use nvfwupd::{
        compute_power::{ComputePowerPaths, ComputeResetResource},
        compute_timing::ComputeFirmwareTiming,
        workflow::{
            ActivationCommand, ActivationMode, ActivationRequest, NvFwUpdError, ServerType,
            SshHostKeyMode, TargetConfig,
        },
        workflow_api::WorkflowContext,
    };

    // Recovery evidence must come from the requested BMC path with either credential type.
    for session_token in [false, true] {
        let fixture = HttpsInventory::start().await;
        let server = &fixture.server;

        let target = TargetConfig {
            ip: "127.0.0.1".into(),
            port: Some(fixture.port),
            username: if session_token { "" } else { "user" }.into(),
            password: if session_token { "" } else { "password" }.into(),
            session_token: session_token.then(|| "session-token".into()),
            server_type: ServerType::GB200,
            verify_tls: false,
            allow_http: false,
            ssh_known_hosts: None,
            ssh_host_key_mode: SshHostKeyMode::TrustOnFirstUse,
        };

        let context = WorkflowContext::new()
            .with_compute_reset(
                ComputeResetResource::Manager,
                redfish_client::ResetType::ForceRestart,
                ComputePowerPaths {
                    system_state_path: Some("/manager".into()),
                    bmc_ready_path: Some("/redfish/v1".into()),
                    ..ComputePowerPaths::default()
                },
            )
            .with_compute_timing(ComputeFirmwareTiming {
                bmc_recovery_attempts: 1,
                bmc_recovery_interval: Duration::ZERO,
                ..ComputeFirmwareTiming::default()
            });

        Mock::given(method("GET"))
            .and(path("/manager"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "Actions": {"#Manager.Reset": {"target": "/reset"}},
            })))
            .expect(2)
            .mount(server)
            .await;

        Mock::given(method("POST"))
            .and(path("/reset"))
            .respond_with(ResponseTemplate::new(202).insert_header("Location", "/monitor"))
            .expect(1)
            .mount(server)
            .await;

        Mock::given(method("GET"))
            .and(path("/monitor"))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(server)
            .await;

        Mock::given(method("GET"))
            .and(path("/redfish/v1"))
            .respond_with(ResponseTemplate::new(301).insert_header("Location", "/redfish/v1/"))
            .expect(1)
            .mount(server)
            .await;

        Mock::given(method("GET"))
            .and(path("/redfish/v1/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
            .expect(0)
            .mount(server)
            .await;

        let result = context
            .activate_firmware(
                target,
                ActivationRequest {
                    mode: ActivationMode::SingleCommand(ActivationCommand::PowerCycle),
                    cancellation: None,
                },
            )
            .await;

        assert!(
            matches!(result, Err(NvFwUpdError::Timeout { .. })),
            "session_token={session_token}: {result:?}"
        );

        server.verify().await;
    }
}

#[tokio::test]
async fn compute_inventory_rejects_https_to_http_redirects_even_with_http_fallback_enabled() {
    use nvfwupd::workflow::{ServerType, SshHostKeyMode, TargetConfig};
    use nvfwupd::workflow_api::WorkflowContext;

    for status in [302, 307, 308] {
        let fixture = HttpsInventory::start().await;
        let destination = MockServer::start().await;

        let target = TargetConfig {
            ip: "127.0.0.1".into(),
            username: "test-user".into(),
            password: "test-password".into(),
            session_token: None,
            port: Some(fixture.port),
            server_type: ServerType::DGX,
            verify_tls: false,
            allow_http: true,
            ssh_known_hosts: None,
            ssh_host_key_mode: SshHostKeyMode::TrustOnFirstUse,
        };

        Mock::given(method("GET"))
            .and(path(INVENTORY))
            .respond_with(ResponseTemplate::new(status).insert_header(
                "Location",
                format!("{}{INVENTORY}", destination.uri()).as_str(),
            ))
            .expect(1)
            .mount(&fixture.server)
            .await;

        let result = WorkflowContext::new().get_firmware_inventory(target).await;

        assert!(
            result.is_err(),
            "{status}: a downgrade must not complete inventory"
        );

        assert!(
            destination.received_requests().await.unwrap().is_empty(),
            "{status}: an HTTPS redirect must never send an HTTP request"
        );
    }
}

fn compute_node(node_type: NodeType, port: u16, with_policy: bool) -> NodeInstance {
    let catalog = HardwareProfileCatalog::built_in().unwrap();
    let mut runtime = catalog.runtime_config_for_request(node_type).unwrap();
    let NodeRuntimeConfig::RedfishNvfwupdCompute(compute) = &mut runtime;
    compute.firmware_timing.inventory_recovery_retries = 1;
    compute.firmware_timing.inventory_recovery_retry_interval = Duration::ZERO;
    let mut config = NodeConfig::new("compute", node_type, "127.0.0.1");
    let endpoint = config.bmc_endpoint.as_mut().unwrap();
    endpoint.endpoint.port = port;
    endpoint.dangerously_accept_invalid_certs = true;
    endpoint.credentials = Some(EndpointCredentials::UserPass {
        username: "admin".into(),
        password: "test-password".into(),
    });
    config.runtime_config = Some(runtime);
    config.expected_inventory = with_policy.then(|| ExpectedInventoryPolicy {
        profile: "operator-expectations".into(),
        ap_names: vec!["FW_TEST".into(), "FW_REQUIRED".into()].into(),
        flint_device_counts: Arc::default(),
    });
    NodeInstance::from_config(&config, "rack").unwrap()
}

/// Minimal PLDM package containing version 1.0 for one component, independent of hardware.
fn firmware_package(component: &[u8]) -> tempfile::NamedTempFile {
    let mut bytes = vec![
        0xF0, 0x18, 0x87, 0x8C, 0xCB, 0x7D, 0x49, 0x43, 0x98, 0x00, 0xA0, 0x2F, 0x05, 0x9A, 0xCA,
        0x02,
    ];
    bytes.push(1); // Header revision.
    bytes.extend_from_slice(&0u16.to_le_bytes()); // Header size (unused by parser).
    bytes.extend_from_slice(&[0; 13]); // Release date.
    bytes.extend_from_slice(&8u16.to_le_bytes()); // Component bitmap bit length.
    bytes.extend_from_slice(&[1, 4]); // ASCII package version and length.
    bytes.extend_from_slice(b"TEST");
    bytes.push(1); // Device record count.
    bytes.extend_from_slice(&0u16.to_le_bytes()); // Record length.
    bytes.push(0); // Descriptor count.
    bytes.extend_from_slice(&0u32.to_le_bytes()); // Update flags.
    bytes.extend_from_slice(&[1, u8::try_from(component.len()).unwrap()]); // ASCII AP name and length.
    bytes.extend_from_slice(&0u16.to_le_bytes()); // Package data length.
    bytes.push(1); // Select component zero.
    bytes.extend_from_slice(component);
    bytes.extend_from_slice(&1u16.to_le_bytes()); // Component count.
    let payload_offset = bytes.len() as u32 + 22 + 3 + 4;
    bytes.extend_from_slice(&0x000Au16.to_le_bytes()); // Firmware classification.
    bytes.extend_from_slice(&1u16.to_le_bytes()); // Component identifier.
    bytes.extend_from_slice(&0u32.to_le_bytes()); // Comparison stamp.
    bytes.extend_from_slice(&0u16.to_le_bytes()); // Options.
    bytes.extend_from_slice(&1u16.to_le_bytes()); // Activation method.
    bytes.extend_from_slice(&payload_offset.to_le_bytes());
    bytes.extend_from_slice(&4u32.to_le_bytes()); // Payload length.
    bytes.extend_from_slice(&[1, 3]);
    bytes.extend_from_slice(b"1.0");
    bytes.extend_from_slice(&0u32.to_le_bytes()); // Header checksum.
    bytes.extend_from_slice(b"TEST");
    let file = tempfile::Builder::new()
        .suffix(".fwpkg")
        .tempfile()
        .unwrap();
    std::fs::write(file.path(), bytes).unwrap();
    file
}

#[tokio::test]
async fn all_compute_wrappers_enforce_expected_inventory_and_retry_recovery() {
    let package = firmware_package(b"FW_TEST");

    let targets = [FirmwareTarget {
        component: "FW_TEST".into(),
        firmware_file: package.path().to_string_lossy().into_owned(),
        ..FirmwareTarget::default()
    }];
    for node_type in COMPUTE_TYPES {
        // The package and installed FW_TEST versions match in every case. Only
        // the independently configured FW_REQUIRED inventory entry is delayed.
        for (with_policy, recovers, expected_reads) in
            [(true, false, 2), (true, true, 3), (false, false, 1)]
        {
            let mock = HttpsInventory::start().await;
            let reads = Arc::new(AtomicUsize::new(0));
            Mock::given(method("GET"))
                .and(path(INVENTORY))
                .respond_with(move |_: &wiremock::Request| {
                    let mut members = vec![json!({"@odata.id": format!("{INVENTORY}/FW_TEST")})];
                    if reads.fetch_add(1, Ordering::SeqCst) > 0 && recovers {
                        members.push(json!({"@odata.id": format!("{INVENTORY}/FW_REQUIRED")}));
                    }
                    ResponseTemplate::new(200).set_body_json(json!({"Members": members}))
                })
                .expect(expected_reads)
                .mount(&mock.server)
                .await;
            for name in ["FW_TEST", "FW_REQUIRED"] {
                Mock::given(method("GET"))
                    .and(path(format!("{INVENTORY}/{name}")))
                    .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                        "@odata.id": format!("{INVENTORY}/{name}"),
                        "Id": name, "Version": "1.0", "Updateable": true,
                    })))
                    .mount(&mock.server)
                    .await;
            }

            let node = compute_node(node_type, mock.port, with_policy);
            let result = node.verify_firmware_package_versions(&targets).await;
            if with_policy && !recovers {
                let error =
                    result.expect_err("missing operator-required inventory must fail verification");
                assert!(
                    error.to_string().contains("FW_REQUIRED"),
                    "{node_type:?}: {error}"
                );
            } else {
                let summary = result.unwrap_or_else(|error| panic!("{node_type:?}: {error}"));
                assert!(summary.matched, "{node_type:?}: {summary:?}");
                assert_ne!(summary.details["status"], "unverified");
            }
            mock.server.verify().await;
        }
    }
}
