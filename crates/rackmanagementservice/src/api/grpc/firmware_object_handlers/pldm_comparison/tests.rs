// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::super::tests::release_catalog;
use super::super::{FirmwareManifest, FirmwareObjectComponentSelection};
use super::*;

fn example_details() -> rm::PldmComparisonDetails {
    serde_json::from_value(serde_json::json!({
        "status":"mismatch", "all_targets_matched": false, "comparable_components": 2,
        "components": [
            {"name":"FW_BMC_0", "inventory_path":"/redfish/v1/UpdateService/FirmwareInventory/FW_BMC_0", "status":"matched", "package_version":"1", "system_version":"1"},
            {"name":"HGX_FW_GPU_0", "inventory_path":"/redfish/v1/UpdateService/FirmwareInventory/HGX_FW_GPU_0", "status":"mismatched", "package_version":"2", "system_version":"1"},
            {"name":"HGX_FW_GPU_1", "inventory_path":"/redfish/v1/UpdateService/FirmwareInventory/HGX_FW_GPU_1", "status":"unverified", "package_version":"N/A", "system_version":"1"}
        ],
        "mismatches":[{"name":"HGX_FW_GPU_0", "status":"mismatched"}]
    })).unwrap()
}

#[test]
fn pldm_filters_exclude_other_aps_and_recalculate_summary() {
    let node_type = NodeType::ComputeGb300Nvidia;
    for (selector, names, status, all_matched) in [
        ("BMC", vec!["FW_BMC_0"], "matched", true),
        (
            "HMC",
            vec!["HGX_FW_GPU_0", "HGX_FW_GPU_1"],
            "mismatch",
            false,
        ),
        ("hgx_fw_gpu_1", vec!["HGX_FW_GPU_1"], "unverified", false),
        (
            "/redfish/v1/UpdateService/FirmwareInventory/FW_BMC_0",
            vec!["FW_BMC_0"],
            "matched",
            true,
        ),
    ] {
        let (_, selectors) = comparison_selection::resolve(
            node_type,
            FirmwareObjectComponentSelection::components(vec![selector.into()]),
            None,
        );
        let mut details = example_details();
        filter_details(node_type, &mut details, &selectors).unwrap();
        assert_eq!(
            details
                .components
                .iter()
                .map(|row| row.name.as_str())
                .collect::<Vec<_>>(),
            names
        );
        assert_eq!(details.status, status);
        assert_eq!(details.all_targets_matched, all_matched);
        assert_eq!(details.mismatches.len(), usize::from(status == "mismatch"));
        assert_eq!(
            details.comparable_components,
            u32::from(status != "unverified")
        );
    }
}

#[test]
fn vr_indexed_cpld_filter_is_exact_but_unindexed_filter_keeps_group() {
    let node_type = NodeType::SwitchVrnvl72Nvidia;
    for (selector, expected_names, status) in [
        ("CPLD1", vec!["CPLD1"], "matched"),
        ("CPLD", vec!["CPLD1", "CPLD2"], "mismatch"),
    ] {
        let (_, selectors) = comparison_selection::resolve(
            node_type,
            FirmwareObjectComponentSelection::components(vec![selector.into()]),
            None,
        );
        let mut details: rm::PldmComparisonDetails = serde_json::from_value(serde_json::json!({
            "components": [
                {"name":"CPLD1", "inventory_path":"CPLD1", "status":"matched", "system_version":"1", "package_version":"1"},
                {"name":"CPLD2", "inventory_path":"CPLD2", "status":"mismatched", "system_version":"0", "package_version":"1"}
            ]
        })).unwrap();
        filter_details(node_type, &mut details, &selectors).unwrap();
        assert_eq!(
            details
                .components
                .iter()
                .map(|row| row.name.as_str())
                .collect::<Vec<_>>(),
            expected_names
        );
        assert_eq!(details.status, status);
        assert_eq!(details.all_targets_matched, status == "matched");
        assert_eq!(details.mismatches.len(), usize::from(status == "mismatch"));
    }
}

#[test]
fn invalid_ap_lists_available_names_without_mutating_results() {
    let node_type = NodeType::ComputeGb300Nvidia;
    for invalid in ["HGX_FW_GPU_99", "HGX_FW_GPU", "HGX_FW_GPU_*", "", " "] {
        let (_, selectors) = comparison_selection::resolve(
            node_type,
            FirmwareObjectComponentSelection::components(vec!["BMC".into(), invalid.into()]),
            None,
        );
        let mut details = example_details();
        let before = details.clone();
        let error = filter_details(node_type, &mut details, &selectors).unwrap_err();
        assert!(
            error.contains("available AP names: FW_BMC_0, HGX_FW_GPU_0, HGX_FW_GPU_1"),
            "{error}"
        );
        assert_eq!(details, before);
    }
}

#[test]
fn filtering_does_not_hide_parse_failures_or_change_unfiltered_native_results() {
    let mut details = example_details();
    let before = details.clone();
    filter_details(NodeType::ComputeGb300Nvidia, &mut details, &[]).unwrap();
    assert_eq!(details, before);
    details
        .package_parse_errors
        .push(rm::PldmPackageParseError {
            firmware_file: "broken.fwpkg".into(),
            message: "invalid package".into(),
        });
    let (_, selectors) = comparison_selection::resolve(
        NodeType::ComputeGb300Nvidia,
        FirmwareObjectComponentSelection::components(vec!["BMC".into()]),
        None,
    );
    filter_details(NodeType::ComputeGb300Nvidia, &mut details, &selectors).unwrap();
    assert!(!details.all_targets_matched);
    assert_eq!(details.package_parse_errors.len(), 1);
}

#[test]
fn ap_selection_broadens_comparison_packages_but_not_apply_selection() {
    let selection = FirmwareObjectComponentSelection::components(vec!["HGX_FW_GPU_0".into()]);
    let (packages, selectors) =
        comparison_selection::resolve(NodeType::ComputeGb300Nvidia, selection.clone(), None);
    assert!(packages.components.is_empty());
    assert_eq!(selectors.len(), 1);
    assert_eq!(selection.components, ["HGX_FW_GPU_0"]);
    let (packages, _) = comparison_selection::resolve(
        NodeType::ComputeGb300Nvidia,
        FirmwareObjectComponentSelection::components(vec!["BMC".into()]),
        None,
    );
    assert_eq!(packages.components, ["BMC"]);
}

#[test]
fn comparison_groups_use_platform_scope_and_exact_ap_names_do_not_expand() {
    for (node_type, selector, expected, excluded) in [
        (NodeType::SwitchGb300Nvidia, "EROT", "EROT-BMC", "BMC"),
        (NodeType::SwitchGb300Nvidia, "CPLD", "CPLD3", "BMC"),
        (NodeType::SwitchGb300Nvidia, "CPLD2", "CPLD2", "CPLD3"),
        (NodeType::ComputeGb300Nvidia, "CX8", "FW_CX8_0", "FW_CX7_0"),
        (
            NodeType::PowershelfVrnvl72Delta,
            "DeltaPSU",
            "FW_PSU_1",
            "FW_PMC_0",
        ),
    ] {
        let (_, selectors) = comparison_selection::resolve(
            node_type,
            FirmwareObjectComponentSelection::components(vec![selector.into()]),
            None,
        );
        assert!(
            selectors[0].matches(
                node_type,
                expected,
                &format!("/redfish/v1/UpdateService/FirmwareInventory/{expected}")
            ),
            "{selector}"
        );
        assert!(
            !selectors[0].matches(
                node_type,
                excluded,
                &format!("/redfish/v1/UpdateService/FirmwareInventory/{excluded}")
            ),
            "{selector}"
        );
    }
}

#[tokio::test]
async fn stored_prepared_package_without_sha256_is_not_downloaded_again() {
    use super::super::{ArtifactCatalog, Preparation, RackHardwareType};
    let root = tempfile::tempdir().unwrap();
    let mut service = RackManagerServiceImpl::new_for_test();
    service.firmware_dir = root.path().into();
    let config = release_catalog(serde_json::json!([{
        "Type":"Compute Node", "Components":{"Firmware":[{
            "Component":"BMC", "Type":"Prod", "Locations":[{
                "Location":"http://127.0.0.1:1/unreachable.fwpkg", "LocationType":"HTTP", "Type":"Firmware"
            }]
        }]}
    }]));
    let manifest: FirmwareManifest = serde_json::from_value(config.clone()).unwrap();
    let packages = plan::pldm_comparison_artifacts(
        &manifest,
        NodeType::ComputeGb300Nvidia,
        "Prod",
        &FirmwareObjectComponentSelection::all(),
        None,
    )
    .unwrap();
    let artifact = &packages[0];
    let mut catalog = ArtifactCatalog::preparing(&manifest).unwrap();
    catalog.preparation = Preparation::Ready;
    catalog.ready_artifacts.insert(artifact.id.clone());
    service
        .backends
        .firmware_objects
        .create(
            "cached",
            RackHardwareType::any(),
            config,
            Some(serde_json::to_value(&catalog).unwrap()),
        )
        .await
        .unwrap();
    service
        .backends
        .firmware_objects
        .set_available("cached", true)
        .await
        .unwrap();
    let (_, _, cache) = service.comparison_manifest("", "cached").await.unwrap();
    let cache = cache.unwrap();
    let path = artifact.cache_path(&cache.root).unwrap();
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&path, b"already prepared").await.unwrap();
    let scratch = root.path().join("scratch");
    assert_eq!(
        service
            .materialize_pldm_comparison_package(artifact, &scratch, Some(&cache))
            .await
            .unwrap(),
        path
    );
    assert!(!scratch.exists());
    // A stale preparation revision cannot authorize hashless reuse.
    catalog.revision = "wrong-revision".into();
    service
        .backends
        .firmware_objects
        .set_parsed_components_available("cached", serde_json::to_value(catalog).unwrap())
        .await
        .unwrap();
    let (_, _, cache) = service.comparison_manifest("", "cached").await.unwrap();
    assert!(
        artifact
            .prepared_comparison_cache(&cache.unwrap(), false)
            .await
            .is_none()
    );
}

#[test]
fn native_unverified_is_not_reinterpreted_as_failure_or_complete_match() {
    let details: rm::PldmComparisonDetails = serde_json::from_value(serde_json::json!({
        "status":"unverified", "all_targets_matched":false,
        "components":[{"name":"FW_GPU_0", "status":"unverified", "package_version":"N/A"}],
    }))
    .unwrap();
    let response = build_response(
        "object".into(),
        1,
        vec![(
            0,
            "node".into(),
            Ok(rm::NodePldmComparison {
                node_id: "node".into(),
                matched: true,
                details: Some(details),
            }),
        )],
    );
    assert!(response.matched);
    let details = response.nodes[0].details.as_ref().unwrap();
    assert!(!details.all_targets_matched);
    assert_eq!(details.components[0].status, "unverified");
    let json = serde_json::to_value(&response).unwrap();
    assert!(json["nodes"][0]["details"]["components"].is_array());
}

#[test]
fn partial_errors_and_mismatches_have_distinct_execution_status() {
    let mismatch = rm::NodePldmComparison {
        node_id: "mismatch".into(),
        matched: false,
        details: None,
    };
    let response = build_response(
        "id".into(),
        1,
        vec![(0, "mismatch".into(), Ok(mismatch.clone()))],
    );
    assert!(!response.matched);
    assert_eq!(
        response.response.unwrap().status,
        rm::ReturnCode::Success as i32
    );
    let response = build_response(
        "id".into(),
        2,
        vec![
            (1, "mismatch".into(), Ok(mismatch)),
            (0, "failed".into(), Err("unreachable".into())),
        ],
    );
    assert!(!response.matched);
    let common = response.response.unwrap();
    assert_eq!(common.status, rm::ReturnCode::Failure as i32);
    assert_eq!(common.node_results[0].node_id, "failed");
    assert_eq!(common.stats.unwrap().failed_nodes, 1);
    assert!(!build_response("id".into(), 0, vec![]).matched);
}

#[test]
fn pldm_selection_ignores_sot_versions_and_non_pldm_payloads() {
    let manifest: FirmwareManifest = serde_json::from_value(release_catalog(serde_json::json!([{
        "Type":"Compute Node", "Components":{"Firmware":[
            {"Component":"BMC", "Type":"Prod", "Version":"not-used", "Locations":[
                {"Location":"/tmp/bmc.fwpkg", "LocationType":"Local", "Type":"Firmware"},
                {"Location":"/tmp/second.pldm", "LocationType":"Local", "Type":"Firmware"},
                {"Location":"/tmp/attestation.cbor", "LocationType":"Local", "Type":"Attestation"},
                {"Location":"/tmp/firmware.bin", "LocationType":"Local", "Type":"Firmware"}
            ]},
            {"Component":"HMC", "Type":"Dev", "Locations":[
                {"Location":"/tmp/hmc.fwpkg", "LocationType":"Local", "Type":"Firmware"}
            ]}
        ]}
    }])))
    .unwrap();
    let packages = plan::pldm_comparison_artifacts(
        &manifest,
        NodeType::ComputeGb200Nvidia,
        "Prod",
        &FirmwareObjectComponentSelection::components(vec!["BMC".into()]),
        None,
    )
    .unwrap();
    assert_eq!(packages.len(), 2);
    assert_eq!(packages[0].filename, "bmc.fwpkg");
    assert_eq!(packages[1].filename, "second.pldm");
    assert!(
        plan::pldm_comparison_artifacts(
            &manifest,
            NodeType::SwitchGb200Nvidia,
            "Prod",
            &FirmwareObjectComponentSelection::components(vec![]),
            None
        )
        .is_err()
    );
}

#[tokio::test]
async fn pldm_request_requires_exactly_one_source() {
    let service = RackManagerServiceImpl::new_for_test();
    for request in [
        rm::CompareFirmwareObjectByPldmRequest::default(),
        rm::CompareFirmwareObjectByPldmRequest {
            object_id: "id".into(),
            config_json: "{}".into(),
            ..Default::default()
        },
    ] {
        assert_eq!(
            service
                .handle_compare_firmware_object_by_pldm(Request::new(request))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
    }
    assert_eq!(
        service
            .handle_compare_firmware_object_by_pldm(Request::new(
                rm::CompareFirmwareObjectByPldmRequest {
                    object_id: "missing".into(),
                    ..Default::default()
                }
            ))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::NotFound
    );
}
