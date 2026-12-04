// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::api::grpc::node_type_resolver::resolve_node_type;
use crate::config::hardware_profiles::HardwareProfileCatalog;
use crate::orchestrator::job_lifecycle::{JobLifecycleState, JobSpec};
use crate::orchestrator::job_tracker::{JobTracker, RmsJobDomain};

#[tokio::test]
async fn compare_accepts_stored_metadata_without_prepared_artifacts() {
    let service = RackManagerServiceImpl::new_for_test();

    let object = service
        .backends
        .firmware_objects
        .create(
            "stored-compare",
            RackHardwareType("GB300".into()),
            release_catalog(serde_json::json!([{
                "Type":"Compute Node", "Components":{"Firmware":[
                    {"Component":"BMC", "Type":"Prod", "Version":"1.0"}
                ]}
            }])),
            None,
        )
        .await
        .unwrap();
    assert!(!object.available);
    let result = service
        .handle_compare_firmware_object(Request::new(rm::CompareFirmwareObjectRequest {
            object_id: object.id.clone(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(result.object_id, object.id);
    assert!(!result.matches_manifest); // Empty node sets never prove compliance.
    assert!(
        !service
            .backends
            .firmware_objects
            .find_by_id(&object.id)
            .await
            .unwrap()
            .available
    );
}

#[tokio::test]
async fn compare_rejects_ambiguous_sources_and_reports_missing_objects() {
    let service = RackManagerServiceImpl::new_for_test();
    for request in [
        rm::CompareFirmwareObjectRequest::default(),
        rm::CompareFirmwareObjectRequest {
            config_json: "{}".into(),
            object_id: "existing".into(),
            ..Default::default()
        },
    ] {
        assert_eq!(
            service
                .handle_compare_firmware_object(Request::new(request))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
    assert_eq!(
        service
            .handle_compare_firmware_object(Request::new(rm::CompareFirmwareObjectRequest {
                object_id: "missing".into(),
                ..Default::default()
            }))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}

#[test]
fn inventory_selectors_are_exact_and_do_not_silently_ignore_typos() {
    let matched = rm::FirmwareManifestComponentComparison {
        component: "CX9_MT_123".into(),
        installed_component: "FW_CX_0".into(),
        inventory_path: "/redfish/v1/UpdateService/FirmwareInventory/FW_CX_0".into(),
        status: rm::FirmwareComparisonStatus::Matched as i32,
        ..Default::default()
    };
    let base = rm::NodeFirmwareManifestComparison {
        node_id: "compute".into(),
        matches_manifest: false,
        components: vec![
            matched,
            rm::FirmwareManifestComponentComparison {
                component: "BMC".into(),
                status: rm::FirmwareComparisonStatus::Mismatched as i32,
                ..Default::default()
            },
        ],
    };
    for selector in [
        "fw_cx_0",
        "CX9_MT_123",
        "/redfish/v1/UpdateService/FirmwareInventory/FW_CX_0",
    ] {
        let mut result = base.clone();
        filter_comparison_instances(&mut result, &[selector.into()]).unwrap();
        assert_eq!(result.components.len(), 1);
        assert!(result.matches_manifest);
    }
    assert!(filter_comparison_instances(&mut base.clone(), &["FW_CX".into()]).is_err());
    assert!(
        filter_comparison_instances(&mut base.clone(), &["FW_CX_0".into(), "typo".into()]).is_err()
    );
}

#[test]
fn firmware_flash_order_is_selected_by_node_type() {
    assert_eq!(
        get_firmware_flash_order(NodeType::SwitchVrnvl72Nvidia),
        &["bmc", "bios", "sma", "erot", "cpld1"]
    );
    assert_eq!(
        get_firmware_flash_order(NodeType::SwitchGb200Nvidia),
        &["bmc", "fpga", "erot", "cpld", "bios"]
    );
    assert_eq!(
        get_firmware_flash_order(NodeType::ComputeVrnvl72Nvidia),
        get_firmware_flash_order(NodeType::ComputeGb200Nvidia)
    );
    assert_eq!(
        get_firmware_flash_order(NodeType::PowershelfGb300Delta),
        &["DeltaPMC", "LiteOnPMC", "DeltaPSU", "LiteOnPSU"]
    );
    assert_eq!(
        get_firmware_flash_order(NodeType::PowershelfVrnvl72Liteon),
        &["LiteOnPMC", "LiteOnPSU"]
    );
}

#[test]
fn vr_liteon_power_shelf_accepts_pmc_and_all_psu_firmware_components() {
    assert!(firmware_component_allowed_for_node_type(
        NodeType::PowershelfVrnvl72Liteon,
        "LiteOnPMC"
    ));
    // All-PSU firmware uses HttpPushUri, independently of OEM action support.
    assert!(firmware_component_allowed_for_node_type(
        NodeType::PowershelfVrnvl72Liteon,
        "LiteOnPSU"
    ));
    assert!(!firmware_component_allowed_for_node_type(
        NodeType::PowershelfVrnvl72Liteon,
        "DeltaPMC"
    ));
    // GB200/GB300 LiteOn shelves keep both components.
    for node_type in [
        NodeType::PowershelfGb200Liteon,
        NodeType::PowershelfGb300Liteon,
    ] {
        assert!(firmware_component_allowed_for_node_type(
            node_type,
            "LiteOnPSU"
        ));
    }
}

#[test]
fn vr_delta_power_shelf_accepts_only_delta_firmware_components() {
    for component in ["DeltaPMC", "DeltaPSU"] {
        assert!(firmware_component_allowed_for_node_type(
            NodeType::PowershelfVrnvl72Delta,
            component
        ));
    }
    for component in ["LiteOnPMC", "LiteOnPSU"] {
        assert!(!firmware_component_allowed_for_node_type(
            NodeType::PowershelfVrnvl72Delta,
            component
        ));
    }
    assert_eq!(
        get_firmware_flash_order(NodeType::PowershelfVrnvl72Delta),
        get_firmware_flash_order(NodeType::PowershelfGb300Delta)
    );
}

pub(super) fn release_catalog(board_skus: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "ProductName": "TestProduct",
        "Milestones": [{
            "Name": "test-release",
            "State": "Released",
            "BoardSKUs": board_skus
        }]
    })
}

pub(super) fn linkx_manifest() -> FirmwareManifest {
    serde_json::from_value(serde_json::json!({
        "ProductName": "VR-NVL72",
        "Milestones": [{"Name": "test-release", "BoardSKUs": [{
            "SKUID": "vr-test", "Name": "P4109", "Type": "Compute Tray",
            "Components": {"Firmware": [{
                "Component": "LINKX", "Type": "Prod", "Version": "44.40.2035",
                "LinkxRollout": {
                    "current_version": "44.40.2019", "target_version": "44.40.2035",
                    "sha256": "a".repeat(64)
                },
                "Locations": [
                    {"Location": "https://example.test/module.cbor", "LocationType": "HTTPS", "Type": "Binary"},
                    {"Location": "https://example.test/module.bin", "LocationType": "HTTPS", "Type": "Binary"},
                    {"Location": "https://example.test/readme.json", "LocationType": "HTTPS", "Type": "Binary"}
                ]
            }]}
        }]}]
    })).unwrap()
}

#[test]
fn catalog_metadata_preserves_device_order_roles_and_descriptor_only_platforms() {
    let component =
        |name: &str| serde_json::json!({"Component": name, "Type": "Prod", "Version": "1.0"});

    let catalog = release_catalog(serde_json::json!([
        {"Type": "Switch Tray", "Components": {"Firmware": [
            component("BMC+FPGA+EROT"), component("BMC+CPLD+SMA+ERoT+SBIOS")
        ]}},
        {"Type": "Power Shelf", "Components": {"Firmware": [
            component("Delta-PMC"), component("LiteOn PMC")
        ]}},
        {"Type": "Compute Node", "Components": {"Firmware": [component("BMC")]}}
    ]));

    let manifest = FirmwareManifest::try_from(&catalog).unwrap();

    let profiles = HardwareProfileCatalog::default();

    let metadata = metadata::from_manifest_with_profiles(&manifest, Some(&profiles)).unwrap();

    let devices = metadata
        .device_components
        .iter()
        .map(|device| {
            let node_type = resolve_node_type(None, device.node_descriptor.as_ref()).unwrap();
            let descriptor_only = device.node_type == rm::NodeType::Unspecified as i32;

            (node_type, device.device_type.as_str(), descriptor_only)
        })
        .collect::<Vec<_>>();

    assert_eq!(
        devices,
        [
            (NodeType::ComputeGb200Nvidia, "Compute Node", false),
            (NodeType::ComputeGb200Wiwynn, "Compute Node", true),
            (NodeType::ComputeGb200Dell, "Compute Node", true),
            (NodeType::ComputeGb300Nvidia, "Compute Node", false),
            (NodeType::ComputeGb300Lenovo, "Compute Node", false),
            (NodeType::ComputeGb300Supermicro, "Compute Node", true),
            (NodeType::ComputeVrnvl72Nvidia, "Compute Node", false),
            (NodeType::PowershelfGb200Liteon, "Power Shelf", false),
            (NodeType::PowershelfGb200Delta, "Power Shelf", false),
            (NodeType::PowershelfGb300Liteon, "Power Shelf", false),
            (NodeType::PowershelfGb300Delta, "Power Shelf", false),
            (NodeType::PowershelfVrnvl72Liteon, "Power Shelf", true),
            (NodeType::PowershelfVrnvl72Delta, "Power Shelf", true),
            (NodeType::SwitchGb200Nvidia, "Switch Tray", false),
            (NodeType::SwitchGb300Nvidia, "Switch Tray", false),
            (NodeType::SwitchVrnvl72Nvidia, "Switch Tray", false),
        ]
    );
}

#[test]
fn linkx_metadata_is_vr_only_and_comparison_requires_host_inspection() {
    let manifest = linkx_manifest();
    let metadata = metadata::from_manifest(&manifest).unwrap();
    let [device] = metadata.device_components.as_slice() else {
        panic!("only VRNVL72 must expose LINKX");
    };
    assert_eq!(
        device.node_descriptor,
        Some(domain_node_type_to_descriptor(
            NodeType::ComputeVrnvl72Nvidia
        ))
    );
    let [component] = device.components.as_slice() else {
        panic!("expected LINKX")
    };
    assert_eq!(component.name, "LINKX");
    assert_eq!(component.artifacts.len(), 1);
    assert_eq!(component.artifacts[0].filename, "module.bin");
    let expectations = plan::expectations(
        &manifest,
        NodeType::ComputeVrnvl72Nvidia,
        "prod",
        &FirmwareObjectComponentSelection::components(vec!["LINKX".to_owned()]),
    )
    .unwrap();
    let comparison = compare_firmware_object_for_node(
        "vr".to_owned(),
        vec![FirmwareMetadataComparison {
            metadata: expectations[0].clone(),
            installed: vec![],
            status: nvfwupd::workflow::FirmwareMetadataStatus::Unverified,
            reason: "host-side Flint inventory is not included".to_owned(),
        }],
    );
    assert!(!comparison.matches_manifest);
    assert_eq!(comparison.components.len(), 1);
    assert_eq!(
        comparison.components[0].status,
        rm::FirmwareComparisonStatus::Unverified as i32
    );
}

fn nvos_manifest() -> Value {
    release_catalog(serde_json::json!([{
        "Type": "Switch Tray",
        "Components": {"Software": [{
            "Component": "NVOS",
            "Version": "25.02.4440",
            "Type": "Prod",
            "Locations": [{
                "Location": "https://example.test/nvos-amd64-25.02.4440.bin",
                "LocationType": "https",
                "FileName": "nvos-amd64-25.02.4440.bin",
                "PackageName": "TestNVOS",
                "Required": false
            }]
        }]}
    }]))
}

#[test]
fn nvos_metadata_preserves_optional_image_without_a_download_url() {
    let mut config = nvos_manifest();
    let location =
        &mut config["Milestones"][0]["BoardSKUs"][0]["Components"]["Software"][0]["Locations"][0];
    location["Location"] = Value::Null;
    location["LocationType"] = Value::Null;
    let manifest = FirmwareManifest::try_from(&config).unwrap();

    let metadata = metadata::from_manifest(&manifest).unwrap();
    let [image] = metadata.switch_system_images.as_slice() else {
        panic!("metadata-only NVOS image must remain visible");
    };
    assert_eq!(image.software_type, "prod");
    assert_eq!(image.version, "25.02.4440");
    assert_eq!(image.image_filename, "nvos-amd64-25.02.4440.bin");
    assert_eq!(image.package_name, "TestNVOS");
    assert!(!image.required);
    assert!(plan::switch_image(&manifest, "Prod").is_err());
}

#[test]
fn nvos_metadata_preserves_required_policy_separately_from_apply() {
    for required in [Some(false), Some(true), None] {
        let mut config = nvos_manifest();
        config["Milestones"][0]["BoardSKUs"][0]["Components"]["Software"][0]["Locations"][0]["Required"] =
            serde_json::json!(required);
        let manifest = FirmwareManifest::try_from(&config).unwrap();
        let metadata = metadata::from_manifest(&manifest).unwrap();
        assert_eq!(metadata.switch_system_images.len(), 1);
        assert_eq!(
            metadata.switch_system_images[0].required,
            required.unwrap_or(true)
        );
        // Selecting an image for execution requires its bytes even when prefetch was optional.
        assert!(plan::switch_image(&manifest, "Prod").unwrap().required);
    }
}

#[test]
fn nvos_metadata_uses_image_package_not_a_documentation_location() {
    let mut config = nvos_manifest();
    let locations =
        config["Milestones"][0]["BoardSKUs"][0]["Components"]["Software"][0]["Locations"]
            .as_array_mut()
            .unwrap();
    locations[0].as_object_mut().unwrap().remove("FileName");
    locations.insert(
        0,
        serde_json::json!({
            "FileName": "release-notes.pdf", "PackageName": "NotTheImage", "Required": true
        }),
    );
    let metadata = metadata::from_manifest(&FirmwareManifest::try_from(&config).unwrap()).unwrap();
    let [image] = metadata.switch_system_images.as_slice() else {
        panic!("expected only the NVOS image");
    };
    assert_eq!(image.package_name, "TestNVOS");
    assert_eq!(image.image_filename, "nvos-amd64-25.02.4440.bin");
    assert!(!image.required);
}

#[test]
fn nvos_metadata_keeps_board_candidates_even_when_apply_is_ambiguous() {
    let mut config = nvos_manifest();
    let boards = config["Milestones"][0]["BoardSKUs"].as_array_mut().unwrap();
    let mut second = boards[0].clone();
    second["Components"]["Software"][0]["Locations"][0]["FileName"] =
        serde_json::json!("nvos-amd64-25.02.4441.bin");
    boards.push(second);
    let manifest = FirmwareManifest::try_from(&config).unwrap();
    let metadata = metadata::from_manifest(&manifest).unwrap();
    assert_eq!(metadata.switch_system_images.len(), 2);
    assert!(plan::switch_image(&manifest, "Prod").is_err());
}

#[tokio::test]
async fn object_add_get_and_list_expose_metadata_only_optional_nvos() {
    let temp = tempfile::tempdir().unwrap();
    let mut service = RackManagerServiceImpl::new_for_test();
    service.firmware_dir = temp.path().to_path_buf();
    let mut config = nvos_manifest();
    config["Milestones"][0]["BoardSKUs"][0]["Components"]["Software"][0]["Locations"][0]["Location"] =
        Value::Null;
    let added = service
        .handle_add_firmware_object(Request::new(rm::AddFirmwareObjectRequest {
            config_json: config.to_string(),
            hardware_type: "gb200".to_owned(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .object
        .unwrap();
    let retrieved = service
        .handle_get_firmware_object(Request::new(rm::GetFirmwareObjectRequest {
            id: added.id.clone(),
        }))
        .await
        .unwrap()
        .into_inner()
        .object
        .unwrap();
    let listed = service
        .handle_list_firmware_objects(Request::new(rm::ListFirmwareObjectsRequest::default()))
        .await
        .unwrap()
        .into_inner()
        .objects;
    assert_eq!(listed.len(), 1);
    for object in std::iter::once(added)
        .chain(std::iter::once(retrieved))
        .chain(listed)
    {
        assert!(!object.available);

        let status = object.artifact_status.unwrap();

        match status.state() {
            rm::FirmwareObjectPreparationState::Preparing => {
                assert!(status.error_summary.is_empty());
            }
            rm::FirmwareObjectPreparationState::Failed => {
                assert!(!status.error_summary.is_empty());
            }
            state => panic!("unexpected preparation state {state:?}"),
        }

        assert_eq!(status.total_artifacts, 0);
        assert_eq!(status.downloaded_artifacts, 0);

        let metadata = object.metadata.unwrap();
        let [image] = metadata.switch_system_images.as_slice() else {
            panic!("expected NVOS metadata");
        };
        assert_eq!(image.image_filename, "nvos-amd64-25.02.4440.bin");
        assert!(!image.required);
    }
}

#[test]
fn firmware_object_proto_reports_stored_state_and_eligible_artifact_counts() {
    use rm::FirmwareObjectPreparationState as State;

    let mut config = nvos_manifest();

    let locations =
        config["Milestones"][0]["BoardSKUs"][0]["Components"]["Software"][0]["Locations"]
            .as_array_mut()
            .unwrap();

    let duplicate = locations[0].clone();
    locations.push(duplicate);

    locations.push(serde_json::json!({"FileName": "nvos-amd64-25.02.4440.bin"}));

    locations.push(serde_json::json!({
        "Location": "https://example.test/notes.pdf", "LocationType": "https", "FileName": "notes.pdf"
    }));

    let artifacts = plan::catalog_artifacts(&FirmwareManifest::try_from(&config).unwrap()).unwrap();
    let ready_id = artifacts.first().unwrap().id.clone();

    for (stored_state, version, expected) in [
        (
            Some("preparing"),
            artifacts::CATALOG_VERSION,
            State::Preparing,
        ),
        (Some("ready"), artifacts::CATALOG_VERSION, State::Ready),
        (Some("failed"), artifacts::CATALOG_VERSION, State::Failed),
        (None, artifacts::CATALOG_VERSION, State::Unspecified),
        (
            Some("unknown"),
            artifacts::CATALOG_VERSION,
            State::Unspecified,
        ),
        (
            Some("ready"),
            artifacts::CATALOG_VERSION + 1,
            State::Unspecified,
        ),
    ] {
        let parsed_components = stored_state.map(|state| {
            serde_json::json!({
                "format_version": version,
                "revision": "test-revision",
                "preparation": {"state": state, "message": "stored failure"},
                "ready_artifacts": [ready_id, "unrelated-artifact"],
            })
        });

        let now = chrono::Utc::now();

        let firmware = FirmwareObject {
            id: "state-test".to_owned(),
            rack_hardware_type: RackHardwareType::from("gb200"),
            available: expected == State::Ready,
            is_default: false,
            config: config.clone(),
            parsed_components,
            created: now,
            updated: now,
        };

        let response = firmware_object_to_proto_with_profiles(firmware, None);
        let status = response.artifact_status.unwrap();

        assert_eq!(
            status.state(),
            expected,
            "{stored_state:?}, version {version}"
        );

        let readable = expected != State::Unspecified;

        let expected_summary = if expected == State::Failed {
            "stored failure"
        } else {
            ""
        };

        assert_eq!(status.total_artifacts, if readable { 2 } else { 0 });
        assert_eq!(status.downloaded_artifacts, u32::from(readable));
        assert_eq!(status.error_summary, expected_summary);
    }
}

#[test]
fn firmware_object_error_summary_is_bounded_and_preserves_utf8() {
    use crate::api::grpc::artifact_download::ArtifactError;

    let combined = ArtifactError::Multiple(vec![
        ArtifactError::Cache("download failed".to_owned()).context("BMC".to_owned()),
        ArtifactError::Integrity("checksum mismatch".to_owned()).context("HMC".to_owned()),
    ])
    .to_string();

    let suffix = "... [truncated]";
    let prefix_limit = FIRMWARE_OBJECT_ERROR_SUMMARY_MAX_BYTES - suffix.len();
    let config = nvos_manifest();
    let now = chrono::Utc::now();

    for (message, expected) in [
        (String::new(), String::new()),
        (
            combined,
            "artifact preparation failed: BMC: download failed; HMC: checksum mismatch".to_owned(),
        ),
        (
            "x".repeat(FIRMWARE_OBJECT_ERROR_SUMMARY_MAX_BYTES),
            "x".repeat(FIRMWARE_OBJECT_ERROR_SUMMARY_MAX_BYTES),
        ),
        (
            "x".repeat(FIRMWARE_OBJECT_ERROR_SUMMARY_MAX_BYTES + 1),
            format!("{}{suffix}", "x".repeat(prefix_limit)),
        ),
        (
            format!("{}🦀{}", "x".repeat(prefix_limit - 1), "x".repeat(32)),
            format!("{}{suffix}", "x".repeat(prefix_limit - 1)),
        ),
        (
            "é".repeat(FIRMWARE_OBJECT_ERROR_SUMMARY_MAX_BYTES),
            format!("{}{suffix}", "é".repeat(prefix_limit / 2)),
        ),
    ] {
        let firmware = FirmwareObject {
            id: "error-summary-test".to_owned(),
            rack_hardware_type: RackHardwareType::from("gb200"),
            available: false,
            is_default: false,
            config: config.clone(),
            parsed_components: Some(serde_json::json!({
                "format_version": artifacts::CATALOG_VERSION,
                "revision": "test-revision",
                "preparation": {"state": "failed", "message": message},
                "ready_artifacts": [],
            })),
            created: now,
            updated: now,
        };

        let response = firmware_object_to_proto_with_profiles(firmware, None);
        let status = response.artifact_status.unwrap();

        assert_eq!(status.state(), rm::FirmwareObjectPreparationState::Failed);
        assert_eq!(status.error_summary, expected);
        assert!(status.error_summary.len() <= FIRMWARE_OBJECT_ERROR_SUMMARY_MAX_BYTES);
    }
}

#[tokio::test]
async fn add_object_rejects_wrong_field_types_before_persistence() {
    let service = RackManagerServiceImpl::new_for_test();
    let mut config = nvos_manifest();
    config["Milestones"][0]["BoardSKUs"][0]["Components"]["Software"][0]["Locations"][0]["Sha256"] =
        serde_json::json!(17);
    let error = service
        .handle_add_firmware_object(Request::new(rm::AddFirmwareObjectRequest {
            config_json: config.to_string(),
            hardware_type: "gb200".to_owned(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("Locations[0].Sha256"), "{error}");
    assert!(
        service
            .backends
            .firmware_objects
            .list(FirmwareObjectSearchFilter::default())
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn ingestion_rejects_duplicate_known_fields_before_value_conversion() {
    let config = r#"{"ProductName":"first","ProductName":"second","Milestones":[{"Name":"1.0","BoardSKUs":[]}]}"#;

    let error = RackManagerServiceImpl::new_for_test()
        .handle_add_firmware_object(Request::new(rm::AddFirmwareObjectRequest {
            config_json: config.to_owned(),
            hardware_type: "gb200".to_owned(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert!(error.message().contains("duplicate field"));
    let error = config.parse::<FirmwareManifest>().unwrap_err();
    assert!(error.to_string().contains("duplicate field"));
}

#[test]
fn firmware_metadata_results_preserve_statuses_versions_and_identifiers() {
    use nvfwupd::workflow::{FirmwareComponent, FirmwareMetadataStatus};
    for (status, expected) in [
        (
            FirmwareMetadataStatus::Matched,
            rm::FirmwareComparisonStatus::Matched,
        ),
        (
            FirmwareMetadataStatus::Mismatched,
            rm::FirmwareComparisonStatus::Mismatched,
        ),
        (
            FirmwareMetadataStatus::Missing,
            rm::FirmwareComparisonStatus::Missing,
        ),
        (
            FirmwareMetadataStatus::Unverified,
            rm::FirmwareComparisonStatus::Unverified,
        ),
    ] {
        let result = firmware_metadata_comparison_to_proto(FirmwareMetadataComparison {
            metadata: FirmwareManifestExpectation {
                component: "BMC_SKU-A".into(),
                version: "2.0.0".into(),
                sku_id: "0xe7010e70".into(),
                target: "BMC".into(),
                bundle: "BMC".into(),
                matching_bundle: String::new(),
            },
            installed: vec![FirmwareComponent {
                name: "FW_BMC_0".into(),
                version: Some("1.0.0".into()),
                device_class: None,
                inventory_path: Some("/redfish/v1/UpdateService/FirmwareInventory/FW_BMC_0".into()),
                details: serde_json::json!({}),
            }],
            status,
            reason: "platform evidence".into(),
        });
        assert_eq!(result.status, expected as i32);
        assert_eq!(result.component, "BMC_SKU-A");
        assert_eq!(result.sku_id, "0xe7010e70");
        assert_eq!(result.installed_component, "FW_BMC_0");
        assert_eq!(result.installed_version, "1.0.0");
        assert_eq!(result.proposed_version, "2.0.0");
        assert_eq!(result.reason, "platform evidence");
    }
}

#[test]
fn firmware_metadata_comparison_omits_blank_installed_versions() {
    use nvfwupd::workflow::{FirmwareComponent, FirmwareMetadataStatus};
    let installed = |name: &str, version: Option<&str>| FirmwareComponent {
        name: name.into(),
        version: version.map(str::to_owned),
        device_class: None,
        inventory_path: None,
        details: serde_json::json!({}),
    };
    let result = firmware_metadata_comparison_to_proto(FirmwareMetadataComparison {
        metadata: FirmwareManifestExpectation {
            component: "BMC".into(),
            version: "1.0".into(),
            ..Default::default()
        },
        installed: vec![installed("FW_BMC_0", Some(" "))],
        status: FirmwareMetadataStatus::Unverified,
        reason: String::new(),
    });

    assert_eq!(result.installed_version, "");

    let result = firmware_metadata_comparison_to_proto(FirmwareMetadataComparison {
        metadata: FirmwareManifestExpectation {
            component: "BMC".into(),
            version: "1.0".into(),
            ..Default::default()
        },
        installed: vec![installed("FW_BMC_0", Some(""))],
        status: FirmwareMetadataStatus::Unverified,
        reason: String::new(),
    });

    assert_eq!(result.installed_version, "");
}

#[test]
fn firmware_metadata_aggregate_requires_every_component_to_be_matched() {
    use nvfwupd::workflow::FirmwareMetadataStatus;
    let comparison = |status| FirmwareMetadataComparison {
        metadata: FirmwareManifestExpectation {
            component: "BMC".into(),
            version: "1".into(),
            ..Default::default()
        },
        installed: vec![],
        status,
        reason: String::new(),
    };
    assert!(!compare_firmware_object_for_node("compute".into(), vec![]).matches_manifest);
    assert!(
        compare_firmware_object_for_node(
            "compute".into(),
            vec![comparison(FirmwareMetadataStatus::Matched)]
        )
        .matches_manifest
    );
    for status in [
        FirmwareMetadataStatus::Mismatched,
        FirmwareMetadataStatus::Missing,
        FirmwareMetadataStatus::Unverified,
    ] {
        assert!(
            !compare_firmware_object_for_node(
                "compute".into(),
                vec![
                    comparison(FirmwareMetadataStatus::Matched),
                    comparison(status)
                ]
            )
            .matches_manifest
        );
    }
}

#[test]
fn metadata_plan_preserves_bmc_and_hmc_scope_for_identical_subcomponents() {
    let manifest: FirmwareManifest = serde_json::from_value(release_catalog(serde_json::json!([{
        "Type":"Compute Tray", "Components":{"Firmware":[
            {"Component":"BMC","Type":"Prod","SubComponents":[{"Component":"EROT","Version":"1","SKUID":"0x1"}]},
            {"Component":"HMC","Type":"Prod","SubComponents":[{"Component":"EROT","Version":"2","SKUID":"0x1"}]}
        ]}
    }]))).unwrap();
    let expectations = plan::expectations(
        &manifest,
        NodeType::ComputeVrnvl72Nvidia,
        "prod",
        &FirmwareObjectComponentSelection::all(),
    )
    .unwrap();
    assert_eq!(expectations.len(), 2);
    assert!(
        expectations
            .iter()
            .any(|entry| entry.bundle == "BMC" && entry.version == "1")
    );
    assert!(
        expectations
            .iter()
            .any(|entry| entry.bundle == "HMC" && entry.version == "2")
    );
}

#[test]
fn metadata_plan_preserves_subcomponents_without_versions() {
    for known_version in ["1.0", ""] {
        let manifest: FirmwareManifest =
            serde_json::from_value(release_catalog(serde_json::json!([{
                "Type":"Compute Tray", "Components":{"Firmware":[{
                    "Component":"BMC", "Type":"Prod", "Version":"package-label",
                    "SubComponents":[
                        {"Component":"BMC", "Version":known_version},
                        {"Component":"CX9", "Version":" \t "}
                    ]
                }]}
            }])))
            .unwrap();
        let expectations = plan::expectations(
            &manifest,
            NodeType::ComputeVrnvl72Nvidia,
            "prod",
            &FirmwareObjectComponentSelection::all(),
        )
        .unwrap();
        assert_eq!(expectations.len(), 2, "{expectations:?}");
        assert_eq!(expectations[0].component, "BMC");
        assert_eq!(expectations[0].version, known_version);
        assert_eq!(expectations[1].component, "CX9");
        assert!(expectations[1].version.is_empty());
    }
}

#[test]
fn metadata_plan_preserves_selected_bundles_without_versions() {
    for version in [
        serde_json::Value::Null,
        serde_json::json!(""),
        serde_json::json!(" \t "),
    ] {
        let manifest: FirmwareManifest =
            serde_json::from_value(release_catalog(serde_json::json!([{
                "Type":"Compute Tray", "Components":{"Firmware":[
                    {"Component":"BMC", "Type":"Prod", "Version":"1.0"},
                    {"Component":"HMC", "Type":"Prod", "Version":version}
                ]}
            }])))
            .unwrap();
        let expectations = plan::expectations(
            &manifest,
            NodeType::ComputeVrnvl72Nvidia,
            "prod",
            &FirmwareObjectComponentSelection::all(),
        )
        .unwrap();
        assert_eq!(expectations.len(), 2, "{expectations:?}");
        let hmc = expectations
            .iter()
            .find(|entry| entry.component == "HMC")
            .unwrap();
        assert!(hmc.version.is_empty());

        let filtered = plan::expectations(
            &manifest,
            NodeType::ComputeVrnvl72Nvidia,
            "prod",
            &FirmwareObjectComponentSelection::components(vec!["BMC".to_owned()]),
        )
        .unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].component, "BMC");
    }
}

#[test]
fn manifest_component_instance_matching_distinguishes_component_families() {
    assert!(manifest_component_matches_target("GPU_0", "GPU_0"));
    assert!(!manifest_component_matches_target("GPU_0", "GPU_1"));
    assert!(!manifest_component_matches_target(
        "EROT_CPU_0",
        "EROT_FPGA_0"
    ));
    assert!(manifest_component_matches_target("GPU", "GPU_3"));
}

#[test]
fn firmware_object_id_must_be_single_safe_path_component() {
    assert!(validate_firmware_object_id("fw-1").is_ok());
    assert!(validate_firmware_object_id("").is_err());
    assert!(validate_firmware_object_id("..").is_err());
    assert!(validate_firmware_object_id("../evil").is_err());
    assert!(validate_firmware_object_id("nested/evil").is_err());
    assert!(validate_firmware_object_id("nested\\evil").is_err());
}

#[test]
fn accepted_batch_counts_admitted_nodes_not_completed_successes() {
    let response = accepted_batch_with_stats(
        "job-1".to_owned(),
        3,
        2,
        1,
        vec![rm::NodeOperationResult {
            node_id: "node-3".to_owned(),
            status: rm::ReturnCode::Failure.into(),
            error_message: "busy".to_owned(),
        }],
        "queued",
    );
    let Some(stats) = response.stats.as_ref() else {
        panic!("accepted batch should include stats");
    };

    // `successful_nodes` counts child jobs admitted, not firmware applied;
    // one rejected node makes the whole batch a failure and is reported
    // per-node rather than dropped.
    assert_eq!(response.status, rm::ReturnCode::Failure as i32);
    assert_eq!(stats.total_nodes, 3);
    assert_eq!(stats.successful_nodes, 2);
    assert_eq!(stats.failed_nodes, 1);
    assert_eq!(response.node_results.len(), 1);
}

#[tokio::test]
async fn apply_firmware_object_stats_count_created_and_rejected_jobs() {
    let service = RackManagerServiceImpl::new_for_test();

    let mut nodes = Vec::new();
    let mut active_jobs = Vec::new();
    for idx in 0..3 {
        let node_id = format!("node-active-{idx}");
        let active = service
            .job_tracker
            .create_job("rack-1", &node_id, JobType::FirmwareUpdate)
            .unwrap();
        active.progress("running");
        active_jobs.push(active);

        nodes.push(rm::NodeInfo {
            node_id,
            rack_id: "rack-1".to_owned(),
            r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
            ..Default::default()
        });
    }

    for idx in 0..7 {
        nodes.push(rm::NodeInfo {
            node_id: format!("node-created-{idx}"),
            rack_id: "rack-1".to_owned(),
            r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
            ..Default::default()
        });
    }

    let request = rm::ApplyFirmwareObjectRequest {
        rack_id: "rack-1".to_owned(),
        config_json: "not-json".to_owned(),
        access_token: Some("token".to_owned()),
        firmware_type: "prod".to_owned(),
        hardware_type: "gb200".to_owned(),
        nodes: Some(rm::NodeSet { nodes }),
        ..Default::default()
    };

    let Ok(response) = service
        .handle_apply_firmware_object(Request::new(request))
        .await
    else {
        panic!("apply firmware object should return a response");
    };

    let response = response.into_inner();
    let Some(batch) = response.response.as_ref() else {
        panic!("batch response should be present");
    };

    let Some(stats) = batch.stats.as_ref() else {
        panic!("stats should be present");
    };

    assert_eq!(stats.total_nodes, 10);
    assert_eq!(stats.successful_nodes, 7);
    assert_eq!(stats.failed_nodes, 3);
    assert_eq!(response.jobs.len(), 7);
    assert_eq!(batch.node_results.len(), 3);
}

#[tokio::test]
async fn apply_switch_system_image_reports_rejected_switches() {
    let service = RackManagerServiceImpl::new_for_test();

    let mut nodes = Vec::new();
    let mut active_jobs = Vec::new();

    // Two switches are already owned by an in-flight image update, so their
    // apply must be refused rather than admitted alongside it.
    for idx in 0..2 {
        let node_id = format!("sw-busy-{idx}");
        let active = service
            .job_tracker
            .create_job("rack-1", &node_id, JobType::SwitchSystemImageUpdate)
            .unwrap();
        active.progress("running");
        active_jobs.push(active);

        nodes.push(rm::NodeInfo {
            node_id,
            rack_id: "rack-1".to_owned(),
            r#type: Some(rm::NodeType::SwitchGb200Nvidia as i32),
            ..Default::default()
        });
    }

    for idx in 0..3 {
        nodes.push(rm::NodeInfo {
            node_id: format!("sw-idle-{idx}"),
            rack_id: "rack-1".to_owned(),
            r#type: Some(rm::NodeType::SwitchGb200Nvidia as i32),
            ..Default::default()
        });
    }

    let request = rm::ApplySwitchSystemImageRequest {
        rack_id: "rack-1".to_owned(),
        config_json: "not-json".to_owned(),
        hardware_type: "gb200".to_owned(),
        nodes: Some(rm::NodeSet { nodes }),
        ..Default::default()
    };

    let response = service
        .handle_apply_switch_system_image(Request::new(request))
        .await
        .expect("handler should return a response")
        .into_inner();

    let Some(batch) = response.response.as_ref() else {
        panic!("batch response should be present");
    };
    let Some(stats) = batch.stats.as_ref() else {
        panic!("stats should be present");
    };

    assert_eq!(stats.total_nodes, 5);
    assert_eq!(stats.successful_nodes, 3);
    assert_eq!(stats.failed_nodes, 2);
    assert_eq!(response.jobs.len(), 3);
    assert_eq!(batch.status, rm::ReturnCode::Failure as i32);

    let rejected: Vec<&str> = batch
        .node_results
        .iter()
        .map(|result| result.node_id.as_str())
        .collect();
    assert_eq!(rejected, ["sw-busy-0", "sw-busy-1"]);
}

#[tokio::test]
async fn apply_switch_system_image_rejects_duplicate_switch_targets() {
    let service = RackManagerServiceImpl::new_for_test();

    let device = rm::NodeInfo {
        node_id: "sw-1".to_owned(),
        rack_id: "rack-1".to_owned(),
        r#type: Some(rm::NodeType::SwitchGb200Nvidia as i32),
        ..Default::default()
    };

    let request = rm::ApplySwitchSystemImageRequest {
        rack_id: "rack-1".to_owned(),
        config_json: "not-json".to_owned(),
        hardware_type: "gb200".to_owned(),
        nodes: Some(rm::NodeSet {
            nodes: vec![device.clone(), device],
        }),
        ..Default::default()
    };

    let response = service
        .handle_apply_switch_system_image(Request::new(request))
        .await
        .expect("handler should return a response")
        .into_inner();

    let Some(batch) = response.response.as_ref() else {
        panic!("batch response should be present");
    };

    // The repeated switch takes one job, not two concurrent installs.
    assert_eq!(response.jobs.len(), 1);
    assert_eq!(batch.node_results.len(), 1);
    assert!(
        batch.node_results[0].error_message.contains("duplicate"),
        "expected a duplicate-target rejection, got: {}",
        batch.node_results[0].error_message
    );
}

#[tokio::test]
async fn apply_firmware_object_reports_parent_creation_failure_when_tracker_full() {
    let service = RackManagerServiceImpl {
        job_tracker: Arc::new(JobTracker::builder().max_tracked_jobs(1).build().unwrap()),
        ..RackManagerServiceImpl::new_for_test()
    };

    let occupant = service
        .job_tracker
        .create_job("rack-1", "occupant", JobType::FirmwareUpdate)
        .unwrap();
    occupant.progress("running");

    let request = rm::ApplyFirmwareObjectRequest {
        rack_id: "rack-1".to_owned(),
        config_json: "not-json".to_owned(),
        access_token: Some("token".to_owned()),
        firmware_type: "prod".to_owned(),
        hardware_type: "gb200".to_owned(),
        nodes: Some(rm::NodeSet {
            nodes: vec![rm::NodeInfo {
                node_id: "node-1".to_owned(),
                rack_id: "rack-1".to_owned(),
                r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
                ..Default::default()
            }],
        }),
        ..Default::default()
    };

    let response = service
        .handle_apply_firmware_object(Request::new(request))
        .await
        .expect("handler should return a response")
        .into_inner();

    assert!(response.jobs.is_empty());
    let batch = response.response.expect("batch response should be present");
    assert_eq!(batch.status, rm::ReturnCode::Failure as i32);
    assert!(batch.job_id.is_empty());
    assert_eq!(
        batch.message,
        "failed to create parent firmware object apply job"
    );
}

#[tokio::test]
async fn apply_switch_system_image_reports_parent_creation_failure_when_tracker_full() {
    let service = RackManagerServiceImpl {
        job_tracker: Arc::new(JobTracker::builder().max_tracked_jobs(1).build().unwrap()),
        ..RackManagerServiceImpl::new_for_test()
    };

    let occupant = service
        .job_tracker
        .create_job("rack-1", "occupant", JobType::SwitchSystemImageUpdate)
        .unwrap();
    occupant.progress("running");

    let request = rm::ApplySwitchSystemImageRequest {
        rack_id: "rack-1".to_owned(),
        config_json: "not-json".to_owned(),
        hardware_type: "gb200".to_owned(),
        nodes: Some(rm::NodeSet {
            nodes: vec![rm::NodeInfo {
                node_id: "sw-1".to_owned(),
                rack_id: "rack-1".to_owned(),
                r#type: Some(rm::NodeType::SwitchGb200Nvidia as i32),
                ..Default::default()
            }],
        }),
        ..Default::default()
    };

    let response = service
        .handle_apply_switch_system_image(Request::new(request))
        .await
        .expect("handler should return a response")
        .into_inner();

    assert!(response.jobs.is_empty());
    let batch = response.response.expect("batch response should be present");
    assert_eq!(batch.status, rm::ReturnCode::Failure as i32);
    assert!(batch.job_id.is_empty());
    assert_eq!(
        batch.message,
        "failed to create parent switch system image apply job"
    );
}

#[test]
fn precreate_firmware_jobs_rejects_active_node_job() {
    let service = RackManagerServiceImpl::new_for_test();

    let active = service
        .job_tracker
        .create_job("rack-1", "node-1", JobType::FirmwareUpdate)
        .unwrap();
    active.progress("running");
    let device = rm::NodeInfo {
        node_id: "node-1".to_owned(),
        rack_id: "rack-1".to_owned(),
        r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
        ..Default::default()
    };

    let parent_job_id = service
        .job_tracker
        .create_parent_job("rack-1", JobType::FirmwareUpdate)
        .expect("parent job should be created");
    let precreated = service.precreate_firmware_jobs(parent_job_id, vec![device]);

    assert!(!precreated.parent_job_id.is_empty());
    assert!(precreated.jobs.is_empty());
    assert!(precreated.node_jobs.is_empty());
    assert_eq!(precreated.node_results.len(), 1);
    assert_eq!(precreated.failed_nodes, 1);
    assert!(
        precreated.node_results[0]
            .error_message
            .contains(active.id().as_ref())
    );
    assert_eq!(
        service
            .job_tracker
            .get_job(&precreated.parent_job_id)
            .unwrap()
            .state,
        crate::orchestrator::job_lifecycle::JobState::Failed
    );
}

#[test]
fn precreate_firmware_jobs_rejects_unresolved_profiles_without_child_jobs() {
    let service = RackManagerServiceImpl::new_for_test();

    let unknown_device = rm::NodeInfo {
        node_id: "node-1".to_owned(),
        rack_id: "rack-1".to_owned(),
        r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
        node_descriptor: Some(rm::NodeDescriptor {
            attributes: HashMap::from([(
                crate::api::grpc::node_type_resolver::INVENTORY_PROFILE_ATTRIBUTE.to_owned(),
                "unknown-profile".to_owned(),
            )]),
        }),
        ..Default::default()
    };
    let empty_device = rm::NodeInfo {
        node_id: "node-2".to_owned(),
        rack_id: "rack-1".to_owned(),
        r#type: Some(rm::NodeType::ComputeGb200Nvidia as i32),
        node_descriptor: Some(rm::NodeDescriptor {
            attributes: HashMap::from([(
                crate::api::grpc::node_type_resolver::INVENTORY_PROFILE_ATTRIBUTE.to_owned(),
                " ".to_owned(),
            )]),
        }),
        ..Default::default()
    };

    let parent_job_id = service
        .job_tracker
        .create_parent_job("rack-1", JobType::FirmwareUpdate)
        .expect("parent job should be created");
    let precreated =
        service.precreate_firmware_jobs(parent_job_id, vec![unknown_device, empty_device]);

    assert!(!precreated.parent_job_id.is_empty());
    assert!(precreated.jobs.is_empty());
    assert!(precreated.node_jobs.is_empty());
    assert_eq!(precreated.failed_nodes, 2);
    assert_eq!(precreated.node_results.len(), 2);
    assert!(
        precreated.node_results[0]
            .error_message
            .contains("unknown inventory_profile")
    );
    assert!(
        precreated.node_results[1]
            .error_message
            .contains("inventory_profile must not be empty")
    );
    assert_eq!(
        service
            .job_tracker
            .get_job(&precreated.parent_job_id)
            .unwrap()
            .state,
        crate::orchestrator::job_lifecycle::JobState::Failed
    );
}

#[test]
fn failing_precreated_firmware_jobs_seals_handles_and_refreshes_parent() {
    let service = RackManagerServiceImpl::new_for_test();

    let parent_job_id = service
        .job_tracker
        .create_parent_job("rack-1", JobType::FirmwareUpdate)
        .expect("parent job should be created");
    let jobs: Vec<PrecreatedFirmwareJob> = ["node-1", "node-2"]
        .into_iter()
        .map(|node_id| PrecreatedFirmwareJob {
            device: rm::NodeInfo {
                rack_id: "rack-1".to_owned(),
                node_id: node_id.to_owned(),
                ..Default::default()
            },
            pending: service
                .job_tracker
                .create_child_job(&parent_job_id, "rack-1", node_id, JobType::FirmwareUpdate)
                .expect("child job should be created"),
            expected_inventory: None,
            recovery: None,
        })
        .collect();
    let child_job_ids = firmware_job_ids(&jobs);

    mark_firmware_jobs_failed(
        &service.job_tracker,
        jobs,
        JobError::InvalidArgument,
        "invalid firmware object",
    );

    let parent = service
        .job_tracker
        .registry()
        .get(&JobId::from(parent_job_id.as_str()))
        .expect("parent job should exist");
    assert!(matches!(parent.state, JobLifecycleState::Failed { .. }));
    for child_job_id in child_job_ids {
        let child = service
            .job_tracker
            .registry()
            .get(&JobId::from(child_job_id))
            .expect("child job should exist");
        let JobLifecycleState::Failed { message, .. } = child.state else {
            panic!("child job should be failed");
        };
        assert_eq!(message, "invalid firmware object");
    }
}

#[test]
fn failing_precreated_switch_jobs_seals_handles_and_refreshes_parent() {
    let service = RackManagerServiceImpl::new_for_test();

    let parent_job_id = service
        .job_tracker
        .create_parent_job("rack-1", JobType::SwitchSystemImageUpdate)
        .expect("parent job should be created");
    let jobs: Vec<PrecreatedSwitchImageJob> = ["switch-1", "switch-2"]
        .into_iter()
        .map(|node_id| PrecreatedSwitchImageJob {
            device: rm::NodeInfo {
                rack_id: "rack-1".to_owned(),
                node_id: node_id.to_owned(),
                ..Default::default()
            },
            pending: service
                .job_tracker
                .create_child_job(
                    &parent_job_id,
                    "rack-1",
                    node_id,
                    JobType::SwitchSystemImageUpdate,
                )
                .expect("child job should be created"),
        })
        .collect();
    let child_job_ids = switch_image_job_ids(&jobs);

    mark_switch_jobs_failed(&service.job_tracker, jobs, "invalid switch image");

    let parent = service
        .job_tracker
        .registry()
        .get(&JobId::from(parent_job_id.as_str()))
        .expect("parent job should exist");
    assert!(matches!(parent.state, JobLifecycleState::Failed { .. }));
    for child_job_id in child_job_ids {
        let child = service
            .job_tracker
            .registry()
            .get(&JobId::from(child_job_id))
            .expect("child job should exist");
        let JobLifecycleState::Failed { message, .. } = child.state else {
            panic!("child job should be failed");
        };
        assert_eq!(message, "invalid switch image");
    }
}

// The ephemeral object cache cleanup is a generic job_lifecycle operation
// shared by firmware and switch batches, so exercise it directly against a
// bare JobRegistry rather than standing up a full JobTracker.
#[tokio::test]
async fn cleanup_removes_ephemeral_cache_after_jobs_terminal() {
    let registry = Arc::new(JobRegistry::<RmsJobDomain>::new(Duration::from_secs(3600)));
    let pending = registry
        .create_leaf(JobSpec::new(
            "rack-1",
            "switch-1",
            "Queued",
            tracing::Span::none(),
        ))
        .unwrap();
    let job_id = pending.id().to_string();

    let temp = tempfile::tempdir().unwrap();
    let cache_dir = temp.path().join("firmware_objects_ephemeral").join("fw-1");
    tokio::fs::create_dir_all(&cache_dir).await.unwrap();
    tokio::fs::write(cache_dir.join("nvos.bin"), b"image")
        .await
        .unwrap();

    let cleanup = tokio::spawn(cleanup_ephemeral_object_cache_after_jobs(
        registry.clone(),
        vec![job_id.clone()],
        cache_dir.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(cache_dir.exists());

    pending.complete("done", "");
    tokio::time::timeout(Duration::from_secs(1), cleanup)
        .await
        .unwrap()
        .unwrap();
    assert!(!cache_dir.exists());
}

#[tokio::test]
async fn cleanup_treats_missing_job_as_terminal() {
    let registry = Arc::new(JobRegistry::<RmsJobDomain>::new(Duration::from_secs(3600)));
    let temp = tempfile::tempdir().unwrap();
    let cache_dir = temp.path().join("firmware_objects_ephemeral").join("fw-1");
    tokio::fs::create_dir_all(&cache_dir).await.unwrap();

    cleanup_ephemeral_object_cache_after_jobs(
        registry,
        vec!["missing-job".to_owned()],
        cache_dir.clone(),
    )
    .await;

    assert!(!cache_dir.exists());
}

// The detached tracked supervisor must still remove the cache directory once
// the child jobs reach a terminal state, even though the caller never awaits
// the join handle.
#[tokio::test]
async fn spawn_cleanup_removes_cache_after_child_terminal() {
    let registry = Arc::new(JobRegistry::<RmsJobDomain>::new(Duration::from_secs(3600)));
    let pending = registry
        .create_leaf(JobSpec::new(
            "rack-1",
            "switch-1",
            "Queued",
            tracing::Span::none(),
        ))
        .unwrap();
    let job_id = pending.id().to_string();

    let temp = tempfile::tempdir().unwrap();
    let cache_dir = temp.path().join("firmware_objects_ephemeral").join("fw-1");
    tokio::fs::create_dir_all(&cache_dir).await.unwrap();

    spawn_ephemeral_object_cache_cleanup(registry.clone(), vec![job_id.clone()], cache_dir.clone());
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(cache_dir.exists());

    pending.complete("done", "");
    wait_until_removed(&cache_dir, Duration::from_secs(1)).await;
    assert!(!cache_dir.exists());
}

async fn wait_until_removed(path: &Path, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while path.exists() {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[test]
fn gb200_bf3_bfb_selection_is_rejected() {
    for node_type in [NodeType::ComputeGb200Nvidia, NodeType::ComputeGb200Wiwynn] {
        let error = component_filter_selection(
            node_type,
            &rm::FirmwareObjectComponentFilter {
                components: vec!["BF3_BFB".to_owned()],
            },
        )
        .expect_err("BF3_BFB must remain unsupported");

        assert!(error.contains("BF3_NIC"));
    }
}
