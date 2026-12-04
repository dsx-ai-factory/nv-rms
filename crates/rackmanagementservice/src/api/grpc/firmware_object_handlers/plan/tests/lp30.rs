// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use librms::protos::rack_manager as rm;

fn lp30_manifest() -> FirmwareManifest {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/lp30_management_bundles.json"
    )))
    .expect("valid LP30 management bundle fixture")
}

#[test]
fn lp30_selects_only_management_packages_in_flash_order() {
    for product in ["LP30", "LPX30", " lPx30 "] {
        let mut manifest = lp30_manifest();
        manifest.product_name = product.to_owned();
        assert_eq!(resolve_channel(&manifest, "").unwrap(), "prod");
        let artifacts = catalog_artifacts(&manifest).unwrap();
        assert_eq!(artifacts.len(), 2);
        assert!(
            artifacts
                .iter()
                .all(|artifact| artifact.filename.ends_with(".fwpkg"))
        );
        for requested in ["", "prod"] {
            let plan = plan_request(
                &manifest,
                NodeType::ComputeLp30Nvidia,
                requested,
                &FirmwareObjectComponentSelection::default_only(),
            )
            .unwrap();
            assert_eq!(plan.targets.len(), 2);
            assert_eq!(
                plan.targets[0].transport_target(),
                "/redfish/v1/Chassis/HGX_Chassis_0"
            );
            assert!(plan.targets[0].artifact.filename.contains("-HMC_"));
            assert_eq!(plan.targets[1].transport_target(), "");
            assert!(plan.targets[1].artifact.filename.contains("-BMC_"));
        }
        let metadata = super::super::super::metadata::from_manifest(&manifest).unwrap();
        assert_eq!(metadata.device_components.len(), 1);
        let lp30 = metadata
            .device_components
            .iter()
            .find(|entry| {
                entry.node_descriptor.as_ref().is_some_and(|descriptor| {
                    descriptor
                        .attributes
                        .get("product_family")
                        .is_some_and(|family| family == "lp30")
                })
            })
            .expect("LP30 descriptor metadata");
        assert_eq!(lp30.node_type, rm::NodeType::Unspecified as i32);
        assert_eq!(lp30.device_type, "Compute Node");
        assert_eq!(lp30.components.len(), 2);
        assert!(
            lp30.components
                .iter()
                .all(|component| component.artifacts.len() == 1)
        );
    }
}

#[test]
fn lp30_and_gb200_cannot_select_each_others_management_firmware() {
    let gb200 = compute_manifest();
    let selection = FirmwareObjectComponentSelection::components(vec!["BMC".into()]);
    for (manifest, wrong_node) in [
        (&lp30_manifest(), NodeType::ComputeGb200Nvidia),
        (&gb200, NodeType::ComputeLp30Nvidia),
    ] {
        for profile in [
            None,
            crate::config::hardware_profiles::built_in_profile(wrong_node),
        ] {
            assert!(matches!(
                firmware_plan_with_profile(manifest, wrong_node, "prod", &selection, profile),
                Err(PlanError::NoComponents(_))
            ));
            assert!(matches!(
                expectations_with_profile(manifest, wrong_node, "prod", &selection, profile),
                Err(PlanError::NoComponents(_))
            ));
        }
    }
    let metadata = super::super::super::metadata::from_manifest(&gb200).unwrap();
    assert!(!metadata.device_components.iter().any(|entry| {
        entry.node_descriptor.as_ref().is_some_and(|descriptor| {
            descriptor
                .attributes
                .get("product_family")
                .is_some_and(|family| family == "lp30")
        })
    }));
}

#[test]
fn lp30_component_filters_select_only_the_requested_management_package() {
    let manifest = lp30_manifest();
    for component in ["HMC", "BMC"] {
        let plan = plan_request(
            &manifest,
            NodeType::ComputeLp30Nvidia,
            "prod",
            &FirmwareObjectComponentSelection::components(vec![component.to_owned()]),
        )
        .unwrap();
        assert_eq!(plan.targets.len(), 1);
        assert!(
            plan.targets[0]
                .artifact
                .filename
                .contains(&format!("-{component}_"))
        );
    }
    for component in ["LINKX", "CX7", "CX8", "BF3_NIC"] {
        assert!(!firmware_component_allowed_for_node_type(
            NodeType::ComputeLp30Nvidia,
            component
        ));
    }
}

#[test]
fn lp30_inference_preserves_explicit_metadata_and_excludes_recovery() {
    let mut manifest = lp30_manifest();
    let mut component = manifest.milestones[0].board_skus[0].components.firmware[0].clone();
    component.channel = Some("Dev".to_owned());
    assert_eq!(channel(&manifest, &component), Some("Dev"));
    let mut location = component.locations[1].clone();
    location.artifact_type = Some("Certificate".to_owned());
    assert!(!payload_location(&manifest, &component, &location));
    location.artifact_type = None;
    location.location =
        Some("https://example.invalid/lp30/hmc_recovery_prod-signed.fwpkg".to_owned());
    assert!(!payload_location(&manifest, &component, &location));
    component.component = "CX7".to_owned();
    component.channel = None;
    assert_eq!(channel(&manifest, &component), None);
    assert!(!payload_location(
        &manifest,
        &component,
        &component.locations[1]
    ));
    manifest.product_name = "UnrelatedProduct".to_owned();
    component.component = "HMC".to_owned();
    assert_eq!(channel(&manifest, &component), None);
    assert!(!payload_location(
        &manifest,
        &component,
        &component.locations[1]
    ));
}
