// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use rackmanagementservice::config::hardware_profiles::HardwareProfileCatalog;
use rackmanagementservice::config::hardware_profiles::HardwareUpdatePlan;

#[tokio::test]
async fn firmware_preparation_failures_report_profile_or_code_default_provenance() {
    let yaml = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../hardware-profiles/v1/compute_gb200_nvidia.yaml"
    ));
    let customized = yaml.replace("HGX_Chassis_0", "HGX_Custom_0");
    let expected_hash = HardwareUpdatePlan::from_yaml_str(&customized)
        .unwrap()
        .source_sha256()
        .to_owned();
    for (source, contents) in [
        ("profile", Some(customized)),
        ("code_defaults", None),
        (
            "code_defaults",
            Some(yaml.replacen("enabled: true", "enabled: false", 1)),
        ),
    ] {
        let profiles = TempDir::new().unwrap();
        let firmware = TempDir::new().unwrap();
        if let Some(contents) = contents {
            std::fs::write(profiles.path().join("gb200.yaml"), contents).unwrap();
        }
        let (mut server, mut client) =
            start_profile_server(profiles.path(), firmware.path(), Backends::memory()).await;
        let response = client
            .apply_firmware_object(ApplyFirmwareObjectRequest {
                rack_id: "rack-01".into(),
                config_json: "not-json".into(),
                hardware_type: "gb200".into(),
                nodes: Some(NodeSet {
                    nodes: vec![compute_node("compute-01", "rack-01", 1)],
                }),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.jobs.len(), 1);
        let child = poll_job_until_terminal_within(
            &mut client,
            &response.jobs[0].job_id,
            Duration::from_secs(10),
        )
        .await;

        assert_eq!(child.execution_state, JobExecutionState::Failed as i32);
        let result: serde_json::Value = serde_json::from_str(&child.result_json).unwrap();
        assert_eq!(result["hardware_config_source"], source);
        assert_eq!(result["node_type"], "compute_gb200_nvidia");
        assert!(result["rms_build"]["git_sha"].is_string());
        if source == "profile" {
            assert_eq!(result["hardware_profile"], "compute_gb200_nvidia");
            assert_eq!(result["hardware_profile_sha256"], expected_hash);
            assert_eq!(result["hardware_profile_schema_version"], 1);
        } else {
            for key in [
                "hardware_profile",
                "hardware_profile_sha256",
                "hardware_profile_schema_version",
            ] {
                assert!(result.get(key).is_none(), "{key}: {result}");
            }
        }
        server.stop_and_await_terminal().await;
    }
}

fn bmc_target(object: &FirmwareObject) -> &str {
    &object
        .metadata
        .as_ref()
        .unwrap()
        .device_components
        .iter()
        .find(|device| device.node_type == NodeType::ComputeGb200Nvidia as i32)
        .unwrap()
        .components
        .iter()
        .find(|component| component.name == "BMC")
        .unwrap()
        .artifacts[0]
        .target
}

async fn start_profile_server(
    profiles: &Path,
    firmware: &Path,
    backends: Backends,
) -> (GrpcServer, RackManagerClient<tonic::transport::Channel>) {
    let catalog = HardwareProfileCatalog::load_directory(profiles).unwrap();
    let mut server = GrpcServer::new(
        0,
        Arc::new(RackManager::new()),
        Arc::new(JobTracker::new()),
        backends,
    )
    .with_firmware_dir(firmware)
    .with_insecure_listener()
    .with_hardware_profiles(catalog);
    let (incoming, port) = server.bind_localhost_ephemeral_port().unwrap();
    server.start_with_bound_incoming(incoming).await.unwrap();
    let client = RackManagerClient::connect(format!("http://127.0.0.1:{port}"))
        .await
        .unwrap();
    (server, client)
}

#[tokio::test]
async fn profile_changes_take_effect_after_server_restart() {
    let profiles = TempDir::new().unwrap();
    let yaml = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../hardware-profiles/v1/compute_gb200_nvidia.yaml"
    ));
    let path = profiles.path().join("gb200.yaml");
    std::fs::write(&path, yaml).unwrap();
    let firmware = TempDir::new().unwrap();
    let backends = Backends::memory();
    let (mut server, mut client) =
        start_profile_server(profiles.path(), firmware.path(), backends.clone()).await;
    let source = firmware.path().join("source.fwpkg");
    std::fs::write(&source, b"metadata fixture").unwrap();
    let original = client
        .add_firmware_object(AddFirmwareObjectRequest {
            hardware_type: "gb200".into(),
            config_json: firmware_object_release_catalog_json(
                "startup-profiles",
                serde_json::json!([{
                    "Type": "Compute Tray", "Components": {"Firmware": [{
                        "Component": "BMC", "Type": "Prod", "Locations": [{
                            "Location": source, "LocationType": "file", "Type": "Firmware"
                        }]
                    }]}
                }]),
            ),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .object
        .unwrap();
    assert_eq!(bmc_target(&original), "");
    let replacement = yaml.replace(
        "driver_default_targets: true",
        "request_targets: [/redfish/v1/Managers/AfterRestart]",
    );
    server.stop_and_await_terminal().await;
    std::fs::write(&path, replacement).unwrap();
    let (mut restarted, mut client) =
        start_profile_server(profiles.path(), firmware.path(), backends.clone()).await;
    let updated = client
        .get_firmware_object(GetFirmwareObjectRequest {
            id: original.id.clone(),
        })
        .await
        .unwrap()
        .into_inner()
        .object
        .unwrap();
    assert_eq!(bmc_target(&updated), "/redfish/v1/Managers/AfterRestart");
    restarted.stop_and_await_terminal().await;

    // Removing or disabling the override restores code defaults on the next restart.
    for contents in [
        None,
        Some(yaml.replacen("enabled: true", "enabled: false", 1)),
    ] {
        match contents {
            Some(contents) => std::fs::write(&path, contents).unwrap(),
            None => std::fs::remove_file(&path).unwrap(),
        }
        let (mut fallback, mut client) =
            start_profile_server(profiles.path(), firmware.path(), backends.clone()).await;
        let restored = client
            .get_firmware_object(GetFirmwareObjectRequest {
                id: original.id.clone(),
            })
            .await
            .unwrap()
            .into_inner()
            .object
            .unwrap();
        assert_eq!(bmc_target(&restored), "");
        fallback.stop_and_await_terminal().await;
    }
}

/// An operator override must reach the batch upload and the completed job's provenance.
#[tokio::test]
async fn batch_firmware_update_uses_custom_destination_and_profile_hash()
-> Result<(), Box<dyn std::error::Error>> {
    let profiles = TempDir::new()?;

    let yaml = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../hardware-profiles/v1/compute_gb200_nvidia.yaml"
    ));

    let destination = "/redfish/v1/Managers/CustomBMC";

    let configured = yaml.replacen(
        "\n      driver_default_targets: true\n",
        &format!("\n      request_targets: [{destination}]\n"),
        1,
    );

    std::fs::write(profiles.path().join("compute.yaml"), &configured)?;

    let profile = HardwareUpdatePlan::from_yaml_str(&configured)?;
    let catalog = HardwareProfileCatalog::load_directory(profiles.path())?;
    let (bmc, https) = custom_destination_bmc(destination).await;

    let (mut server, mut client) = start_server_with_config(
        Arc::new(RackManager::new()),
        ExpectedInventoryCatalog::default(),
        SwitchTlsRoots {
            insecure_switch: true,
            ..SwitchTlsRoots::default()
        },
        Some(catalog),
    )
    .await;

    let firmware = server.make_synthetic_compute_fwpkg("custom-profile.fwpkg");

    let response = client
        .batch_update_firmware(BatchUpdateFirmwareRequest {
            nodes: Some(NodeSet {
                nodes: vec![compute_node("compute-01", "rack-01", https.port())],
            }),
            firmware_targets: firmware_targets(
                NodeType::ComputeGb200Nvidia,
                &[("BMC", firmware.to_str().ok_or("non-UTF-8 firmware path")?)],
            ),
            force_update: true,
            ..Default::default()
        })
        .await?
        .into_inner();

    assert_eq!(
        batch_response(&response.response).status,
        ReturnCode::Success as i32
    );

    assert_eq!(response.jobs.len(), 1);

    let job_id = &response
        .jobs
        .first()
        .ok_or("missing batch firmware job")?
        .job_id;

    let job = poll_job_until_terminal_within(&mut client, job_id, Duration::from_secs(10)).await;

    assert_eq!(
        job.execution_state,
        JobExecutionState::Completed as i32,
        "{job:?}"
    );

    let result: serde_json::Value = serde_json::from_str(&job.result_json)?;

    assert_eq!(result["hardware_config_source"], "profile");
    assert_eq!(result["hardware_profile"], profile.profile_id());
    assert_eq!(result["hardware_profile_sha256"], profile.source_sha256());
    assert_eq!(result["hardware_profile_schema_version"], 1);

    bmc.verify().await;

    server.stop();

    Ok(())
}

#[tokio::test]
async fn batch_firmware_status_reports_pending_external_ac()
-> Result<(), Box<dyn std::error::Error>> {
    let profiles = TempDir::new()?;

    let source = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../hardware-profiles/v1/compute_gb200_nvidia.yaml"
    ));

    let (profile_settings, _) = source
        .split_once("  targets:\n")
        .ok_or("built-in profile has no firmware targets")?;

    let destination = "/redfish/v1/Managers/CustomBMC";

    let profile = format!(
        "{profile_settings}  targets:
    - id: bmc
      component_key: BMC
      source_components: [BMC]
      request_targets: [{destination}]
      stage: 10
      activate_after_stage: true
      activation_requirements: [external_ac_cycle]
"
    );

    std::fs::write(profiles.path().join("compute.yaml"), profile)?;

    let catalog = HardwareProfileCatalog::load_directory(profiles.path())?;
    let (bmc, https) = custom_destination_bmc(destination).await;

    let (mut server, mut client) = start_server_with_config(
        Arc::new(RackManager::new()),
        ExpectedInventoryCatalog::default(),
        SwitchTlsRoots {
            insecure_switch: true,
            ..SwitchTlsRoots::default()
        },
        Some(catalog),
    )
    .await;

    let firmware = server.make_synthetic_compute_fwpkg("external-ac.fwpkg");

    let response = client
        .batch_update_firmware(BatchUpdateFirmwareRequest {
            nodes: Some(NodeSet {
                nodes: vec![compute_node("compute-01", "rack-01", https.port())],
            }),
            firmware_targets: firmware_targets(
                NodeType::ComputeGb200Nvidia,
                &[("BMC", firmware.to_str().ok_or("non-UTF-8 firmware path")?)],
            ),
            force_update: true,
            activate: true,
            ..Default::default()
        })
        .await?
        .into_inner();

    let batch = batch_response(&response.response);

    assert_eq!(batch.status, ReturnCode::Success as i32);

    let child_id = &response.jobs.first().ok_or("missing child job")?.job_id;

    let parent =
        poll_job_until_terminal_within(&mut client, &batch.job_id, Duration::from_secs(10)).await;

    let child =
        poll_job_until_terminal_within(&mut client, child_id, Duration::from_secs(10)).await;

    let parent_result: serde_json::Value = serde_json::from_str(&parent.result_json)?;
    let child_result: serde_json::Value = serde_json::from_str(&child.result_json)?;

    assert_eq!(parent.execution_state, JobExecutionState::Completed as i32);
    assert_eq!(parent_result["status"], "pending_activation");
    assert!(parent.state_description.contains("external AC"));

    assert_eq!(
        parent_result["pending_activation_nodes"],
        serde_json::json!([{
            "rack_id": "rack-01",
            "node_id": "compute-01",
            "job_id": child_id,
            "activated": false,
            "activation_status": "pending_external_ac_cycle",
            "pending_activation": child_result["pending_activation"],
            "operator_instructions": child_result["operator_instructions"],
        }])
    );

    assert_eq!(
        child_result["pending_activation"][0]["requirement"],
        "external_ac_cycle"
    );

    assert_eq!(
        child_result["pending_activation"][0]["request_targets"],
        serde_json::json!([destination])
    );

    assert!(child_result["operator_instructions"].is_string());

    bmc.verify().await;
    server.stop();

    Ok(())
}

/// Accept an upload only when its multipart body includes the operator's destination.
async fn custom_destination_bmc(destination: &str) -> (wiremock::MockServer, WiremockHttpsProxy) {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let bmc = MockServer::start().await;
    let https = WiremockHttpsProxy::start(*bmc.address()).await;

    for (route, body) in [
        (
            "/redfish/v1",
            serde_json::json!({"UpdateService": {"@odata.id": "/redfish/v1/UpdateService"}}),
        ),
        ("/redfish/v1/Chassis", serde_json::json!({"Members": []})),
        (
            "/redfish/v1/Chassis/Chassis_0",
            serde_json::json!({"Oem": {"Nvidia": {"HardwareWriteProtectEnable": false}}}),
        ),
        (
            "/redfish/v1/UpdateService/FirmwareInventory",
            serde_json::json!({"Members": []}),
        ),
        (
            "/redfish/v1/UpdateService",
            serde_json::json!({"ServiceEnabled": true, "MultipartHttpPushUri": "/redfish/v1/UpdateService/update-multipart"}),
        ),
        (
            "/redfish/v1/TaskService/Tasks",
            serde_json::json!({"Members": []}),
        ),
        (
            "/redfish/v1/TaskService/Tasks/profile-task",
            serde_json::json!({"Id": "profile-task", "TaskState": "Completed", "TaskStatus": "OK", "PercentComplete": 100}),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path(route))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&bmc)
            .await;
    }

    let expected_destination = destination.as_bytes().to_vec();

    Mock::given(method("POST"))
        .and(path("/redfish/v1/UpdateService/update-multipart"))
        .and(move |request: &wiremock::Request| {
            request
                .body
                .windows(expected_destination.len())
                .any(|bytes| bytes == expected_destination.as_slice())
        })
        .respond_with(
            ResponseTemplate::new(202).set_body_json(serde_json::json!({"Id": "profile-task"})),
        )
        .expect(1)
        .mount(&bmc)
        .await;

    (bmc, https)
}
