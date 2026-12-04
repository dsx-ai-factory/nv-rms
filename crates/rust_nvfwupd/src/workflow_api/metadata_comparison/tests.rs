/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

use super::*;
use crate::bmc_access::BmcAccess;
use crate::gb200_rftarget::GB200RFTarget;
use crate::gb200_switch_rftarget::GB200SwitchRFTarget;
use crate::powershelf_rftarget::PowerShelfRFTarget;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const INVENTORY: &str = "/redfish/v1/UpdateService/FirmwareInventory";

#[tokio::test]
async fn reported_cplds_and_erots_keep_scope_and_independent_statuses() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::GB300,
        &inventory(&[
            ("FW_CPLD_0", "0x00 0x0b 0x04 0x02", ""),
            ("FW_CPLD_1", "0x00 0x0b 0x04 0x03", ""),
            ("HGX_FW_CPLD_0", "0.22", ""),
            ("FW_ERoT_BMC_0", "", ""),
            ("HGX_FW_ERoT_CPU_0", "01.04.0031.0000_n04", ""),
        ]),
        &[
            entry("CPLD", "0.11.4.2", "", "BMC"),
            entry("CPLD", "0.22", "", "HMC"),
            entry("EROT", "01.04.0031.0000_n04", "", "BMC"),
            entry("EROT", "01.04.0031.0000_n04", "", "HMC"),
        ],
    )
    .await;
    assert_eq!(result.len(), 5, "{result:?}");
    for (name, expected) in [
        ("FW_CPLD_0", FirmwareMetadataStatus::Matched),
        ("FW_CPLD_1", FirmwareMetadataStatus::Mismatched),
        ("HGX_FW_CPLD_0", FirmwareMetadataStatus::Matched),
        ("FW_ERoT_BMC_0", FirmwareMetadataStatus::Unverified),
        ("HGX_FW_ERoT_CPU_0", FirmwareMetadataStatus::Matched),
    ] {
        let row = result
            .iter()
            .find(|row| row.installed[0].name == name)
            .unwrap();
        assert_eq!(row.status, expected, "{row:?}");
        assert_eq!(row.installed.len(), 1);
    }
}

#[tokio::test]
async fn cx_inventory_excludes_auxiliary_firmware_and_reports_each_version() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    for (platform, component, prefix) in [
        (ServerType::GB300, "CX8", "FW_CX8"),
        (ServerType::VRNVL72, "CX9", "FW_CX"),
    ] {
        let result = compare(
            &target,
            platform,
            &inventory(&[
                (&format!("{prefix}_0"), "1", ""),
                (&format!("{prefix}_1"), "old", ""),
                (&format!("{prefix}_ERoT_0"), "wrong", ""),
                (&format!("{prefix}_SMA_0"), "wrong", ""),
                (&format!("{prefix}_NVConfig_0"), "wrong", ""),
            ]),
            &[entry(component, "1", "", "BMC")],
        )
        .await;
        assert_eq!(result.len(), 2, "{result:?}");
        assert_eq!(result[0].status, FirmwareMetadataStatus::Matched);
        assert_eq!(result[1].status, FirmwareMetadataStatus::Mismatched);
    }
}

#[tokio::test]
async fn ambiguous_fixed_component_uses_case_insensitive_chassis_sku() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/redfish/v1/Chassis/BMC_0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"SKU":"0xE7060E70"})))
        .expect(1)
        .mount(&server)
        .await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "gb300"), None);
    let result = compare(
        &target,
        ServerType::GB300,
        &inventory(&[("FW_BMC_0", "1", "")]),
        &[
            entry("BMC_SKU-A", "1", "0xe7060e70", "BMC"),
            entry("BMC_SKU-B", "2", "0xe7060e71", "BMC"),
        ],
    )
    .await;
    assert_eq!(result.len(), 1, "{result:?}");
    assert_eq!(result[0].status, FirmwareMetadataStatus::Matched);
    assert_eq!(result[0].metadata.sku_id, "0xe7060e70");
}

#[tokio::test]
async fn duplicate_rows_are_collapsed_but_conflicts_are_never_guessed() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    for (second_version, expected) in [
        ("1", FirmwareMetadataStatus::Matched),
        ("2", FirmwareMetadataStatus::Unverified),
    ] {
        let result = compare(
            &target,
            ServerType::GB300,
            &inventory(&[("FW_BMC_0", "1", "")]),
            &[
                entry("BMC", "1", "", "BMC"),
                entry("BMC", second_version, "", "BMC"),
            ],
        )
        .await;
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].status, expected);
    }
}

#[test]
fn comparison_version_normalization_is_component_scoped_and_preserves_segments() {
    assert!(metadata_versions_match(
        "CPLD",
        "0x00 0x0b 0x04 0x02",
        "0.11.4.2"
    ));
    assert!(!metadata_versions_match(
        "CPLD",
        "0x00 0x0b 0x04 0x02",
        "0.22"
    ));
    assert!(!metadata_versions_match("CPLD", "1.10", "11.0"));
    assert!(metadata_versions_match(
        "EROT",
        "01_04_0031_0000_n04",
        "01.04.0031.0000_N04"
    ));
    assert!(!metadata_versions_match("BMC", "1-2", "1.2"));
}

fn entry(component: &str, version: &str, sku: &str, bundle: &str) -> FirmwareVersionMetadata {
    FirmwareVersionMetadata {
        component: component.to_owned(),
        version: version.to_owned(),
        sku_id: sku.to_owned(),
        bundle: bundle.to_owned(),
        ..Default::default()
    }
}

fn inventory(rows: &[(&str, &str, &str)]) -> Map<String, Value> {
    rows.iter()
        .map(|(name, version, sku)| {
            (
                format!("{INVENTORY}/{name}"),
                json!({"Id":name, "Version":version, "SKU":sku}),
            )
        })
        .collect()
}

#[tokio::test]
async fn compute_fixed_components_do_not_require_manifest_sku_on_device() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    for platform in [ServerType::GB200, ServerType::GB300, ServerType::VRNVL72] {
        for (component, name, bundle) in [
            ("BMC_SKU-A_PROD-PROD", "FW_BMC_0", "BMC"),
            ("HMC_SKU-A_PROD-PROD", "HGX_FW_BMC_0", "HMC"),
            ("EROT", "FW_ERoT_BMC_0", "BMC"),
            ("SBIOS_FMC", "HGX_FW_CPU_SBIOS_FMC_0", "HMC"),
        ] {
            for (actual, status) in [
                ("1.2", FirmwareMetadataStatus::Matched),
                ("old", FirmwareMetadataStatus::Mismatched),
            ] {
                let result = compare(
                    &target,
                    platform,
                    &inventory(&[(name, actual, "")]),
                    &[entry(component, "1.2", "0xe7010e70", bundle)],
                )
                .await;
                assert_eq!(
                    result[0].status, status,
                    "{platform:?} {component}: {result:?}"
                );
                assert_eq!(result[0].installed[0].name, name);
                assert_eq!(result[0].metadata.sku_id, "0xe7010e70");
            }
        }
    }
}

#[tokio::test]
async fn compute_sbios_variants_compare_only_their_own_inventory_instances() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    for platform in [ServerType::GB200, ServerType::GB300, ServerType::VRNVL72] {
        let metadata = [
            entry("SBIOS_FMC", "1.0", "", "HMC"),
            entry("SBIOS_FWS", "2.0", "", "HMC"),
        ];
        for (fmc_version, fmc_status) in [
            ("1.0", FirmwareMetadataStatus::Matched),
            ("old", FirmwareMetadataStatus::Mismatched),
        ] {
            let result = compare(
                &target,
                platform,
                &inventory(&[
                    ("HGX_SBIOS_FMC_0", fmc_version, ""),
                    ("HGX_FW_CPU_SBIOS_FMC_1", "1.0", ""),
                    ("HGX_SBIOS_FW_0", "2.0", ""),
                    ("HGX_FW_CPU_SBIOS_FW_1", "2.0", ""),
                ]),
                &metadata,
            )
            .await;
            assert_eq!(result[0].status, fmc_status, "{platform:?}: {result:?}");
            assert_eq!(result.len(), 4);
            assert!(result.iter().all(|row| row.installed.len() == 1));
            assert!(result[1..]
                .iter()
                .all(|row| row.status == FirmwareMetadataStatus::Matched));
            assert!(result[..2]
                .iter()
                .all(|row| row.installed[0].name.contains("SBIOS_FMC_")));
            assert!(result[2..]
                .iter()
                .all(|row| row.installed[0].name.contains("SBIOS_FW_")));
        }
    }
}

#[tokio::test]
async fn missing_sbios_variant_cannot_match_another_variant_at_the_same_version() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    for (component, other_inventory) in [
        ("SBIOS_FMC", "HGX_SBIOS_FW_0"),
        ("SBIOS_FWS", "HGX_SBIOS_FMC_0"),
    ] {
        let result = compare(
            &target,
            ServerType::VRNVL72,
            &inventory(&[(other_inventory, "1.0", "")]),
            &[entry(component, "1.0", "", "HMC")],
        )
        .await;
        assert_eq!(
            result[0].status,
            FirmwareMetadataStatus::Missing,
            "{result:?}"
        );
        assert!(result[0].installed.is_empty());
    }
}

#[tokio::test]
async fn vr_cx9_metadata_matches_every_reported_fw_cx_instance() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let inventory = (0..8)
        .map(|index| {
            (
                format!("{INVENTORY}/FW_CX_{index}"),
                json!({"Id":format!("FW_CX_{index}"), "Version":"10.20.3040"}),
            )
        })
        .collect();
    let result = compare(
        &target,
        ServerType::VRNVL72,
        &inventory,
        &[entry(
            "CX9_MT_0000000001",
            "10.20.3040",
            "0xe7020e70",
            "BMC",
        )],
    )
    .await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Matched);
    assert_eq!(result.len(), 8);
    assert!(result
        .iter()
        .all(|row| row.installed.len() == 1 && row.status == FirmwareMetadataStatus::Matched));
}

#[tokio::test]
async fn compute_gpu_and_sma_use_sku_and_do_not_query_when_inventory_has_it() {
    let server = MockServer::start().await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "vrnvl72"), None);
    let inventory = inventory(&[
        ("HGX_FW_GPU_0", "old", "sku-a"),
        ("HGX_FW_GPU_1", "90.00.00.00.01", "sku-b"),
        ("HGX_FW_GPU_SMA_0", "0003.01.0001.0000", "0xe7040e70"),
        (
            "HGX_FW_ProcessorModule_SMA_0",
            "0004.01.0001.0000",
            "0xe7040e71",
        ),
    ]);
    let result = compare(
        &target,
        ServerType::VRNVL72,
        &inventory,
        &[
            entry("GPU_EXAMPLE_SKU200", "90.00.00.00.01", "SKU-B", "HMC"),
            entry("SMA_GPU-MCXN556", "0003.01.0001.0000", "0xe7040e70", "HMC"),
            entry("SMA_HPM-MCXN556", "0004.01.0001.0000", "0xe7040e71", "HMC"),
        ],
    )
    .await;
    for (comparison, name) in result.iter().zip([
        "HGX_FW_GPU_1",
        "HGX_FW_GPU_SMA_0",
        "HGX_FW_ProcessorModule_SMA_0",
    ]) {
        assert_eq!(
            comparison.status,
            FirmwareMetadataStatus::Matched,
            "{comparison:?}"
        );
        assert_eq!(comparison.installed.len(), 1);
        assert_eq!(comparison.installed[0].name, name);
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn sma_identity_is_read_from_chassis_once_for_multiple_sot_variants() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/redfish/v1/Chassis/IO_Board_SMA_0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"SKU":"0xe7030e70"})))
        .expect(1)
        .mount(&server)
        .await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "vrnvl72"), None);
    let result = compare(
        &target,
        ServerType::VRNVL72,
        &inventory(&[("FW_IO_Board_SMA_0", "0001.01.0001.0000", "")]),
        &[
            entry(
                "SMA_BOARDA-MCXN556",
                "0001.01.0001.0000",
                "0xe7030e70",
                "BMC",
            ),
            entry(
                "SMA_BOARDB-MCXN556",
                "0002.01.0001.0000",
                "0xe7030e71",
                "BMC",
            ),
        ],
    )
    .await;
    assert_eq!(
        result[0].status,
        FirmwareMetadataStatus::Matched,
        "{result:?}"
    );
    assert_eq!(result.len(), 1); // The other SKU is not present on this device.
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn missing_identity_remains_unverified_and_failed_probes_are_not_repeated() {
    let server = MockServer::start().await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "vrnvl72"), None);
    let result = compare(
        &target,
        ServerType::VRNVL72,
        &inventory(&[("FW_IO_Board_SMA_0", "1", "")]),
        &[
            entry("SMA_BOARDA-MCXN556", "1", "0xe7030e70", "BMC"),
            entry("SMA_BOARDB-MCXN556", "2", "0xe7030e71", "BMC"),
        ],
    )
    .await;
    assert!(result
        .iter()
        .all(|c| c.status == FirmwareMetadataStatus::Unverified));
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2); // Chassis, then the RelatedItem fallback.
    assert!(requests
        .iter()
        .all(|request| request.method == wiremock::http::Method::Get));
}

#[tokio::test]
async fn gpu_identity_follows_related_chassis() {
    let server = MockServer::start().await;
    let fw_path = format!("{INVENTORY}/HGX_FW_GPU_0");
    Mock::given(method("GET"))
        .and(path(&fw_path))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "RelatedItem":[{"@odata.id":"/redfish/v1/Chassis/HGX_GPU_0"}]
        })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/redfish/v1/Chassis/HGX_GPU_0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"SKU":"0xe7050e70"})))
        .expect(1)
        .mount(&server)
        .await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "vrnvl72"), None);
    let result = compare(
        &target,
        ServerType::VRNVL72,
        &inventory(&[("HGX_FW_GPU_0", "90.00.00.00.01", "")]),
        &[entry(
            "GPU_EXAMPLE_SKU200",
            "90.00.00.00.01",
            "0xe7050e70",
            "HMC",
        )],
    )
    .await;
    assert_eq!(
        result[0].status,
        FirmwareMetadataStatus::Matched,
        "{result:?}"
    );
}

#[tokio::test]
async fn compute_cpld_uses_model_not_sku_when_platform_requires_it() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/redfish/v1/Chassis/CPLD_0"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"Model":"BP"})))
        .expect(1)
        .mount(&server)
        .await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "gb300"), None);
    let inventory = Map::from_iter([(
        format!("{INVENTORY}/FW_CPLD_0"),
        json!({"Id":"FW_CPLD_0", "Version":"1", "SKU":"not-the-model"}),
    )]);
    let result = compare(
        &target,
        ServerType::GB300,
        &inventory,
        &[entry("CPLD_Backplane", "1", "not-a-model", "BMC")],
    )
    .await;
    assert_eq!(
        result[0].status,
        FirmwareMetadataStatus::Matched,
        "{result:?}"
    );
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn missing_manifest_sku_does_not_guess_gpu_variant() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::GB200,
        &inventory(&[("HGX_FW_GPU_0", "1", "gpu-a")]),
        &[entry("GPU", "1", "", "HMC")],
    )
    .await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Unverified);
    assert_eq!(result[0].installed.len(), 1);
}

#[tokio::test]
async fn unresolved_gpu_does_not_hide_behind_an_identified_matching_gpu() {
    let server = MockServer::start().await;
    let target = GB200RFTarget::new(BmcAccess::mock_with_base_url(server.uri(), "gb200"), None);
    let result = compare(
        &target,
        ServerType::GB200,
        &inventory(&[("HGX_FW_GPU_0", "1", "gpu-a"), ("HGX_FW_GPU_1", "1", "")]),
        &[entry("GPU", "1", "gpu-a", "HMC")],
    )
    .await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Matched);
    assert_eq!(result[1].status, FirmwareMetadataStatus::Unverified);
    assert!(result.iter().all(|row| row.installed.len() == 1));
}

#[tokio::test]
async fn all_switch_erot_instances_are_checked_without_matching_bmc_firmware() {
    let target = GB200SwitchRFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::GB300Switch,
        &inventory(&[
            ("BMC", "other", ""),
            ("EROT-BMC", "1", ""),
            ("EROT-ASIC1", "old", ""),
        ]),
        &[entry("EROT", "1", "ignored", "BMC")],
    )
    .await;
    assert_eq!(
        result
            .iter()
            .find(|row| row.installed[0].name == "EROT-ASIC1")
            .unwrap()
            .status,
        FirmwareMetadataStatus::Mismatched
    );
    assert_eq!(result.len(), 2);
    assert_eq!(
        result
            .iter()
            .find(|row| row.installed[0].name == "EROT-BMC")
            .unwrap()
            .status,
        FirmwareMetadataStatus::Matched
    );
    assert!(result
        .iter()
        .all(|row| row.installed.len() == 1 && row.installed[0].name.starts_with("EROT-")));
}

#[tokio::test]
async fn hmc_and_bmc_entries_do_not_cross_match() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let inventory = inventory(&[
        ("FW_ERoT_BMC_0", "1", ""),
        ("HGX_FW_ERoT_GPU_SXM_0", "2", ""),
    ]);
    let result = compare(
        &target,
        ServerType::VRNVL72,
        &inventory,
        &[
            entry("EROT", "1", "same-sku", "BMC"),
            entry("EROT", "2", "same-sku", "HMC"),
        ],
    )
    .await;
    assert!(
        result
            .iter()
            .all(|c| c.status == FirmwareMetadataStatus::Matched),
        "{result:?}"
    );
    assert_eq!(result[0].installed[0].name, "FW_ERoT_BMC_0");
    assert_eq!(result[1].installed[0].name, "HGX_FW_ERoT_GPU_SXM_0");
}

#[tokio::test]
async fn explicit_inventory_and_indexed_targets_do_not_match_siblings() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let inventory = inventory(&[("HGX_FW_GPU_0", "old", "gpu"), ("HGX_FW_GPU_1", "1", "gpu")]);
    let mut selected = entry("GPU_0", "1", "gpu", "HMC");
    selected.target = "/redfish/v1/Chassis/HGX_Chassis_0".to_owned();
    let result = compare(&target, ServerType::GB200, &inventory, &[selected.clone()]).await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Mismatched);
    assert_eq!(result[0].installed.len(), 1);
    assert_eq!(result[0].installed[0].name, "HGX_FW_GPU_0");
    selected.target = format!("{INVENTORY}/HGX_FW_GPU_2");
    let result = compare(&target, ServerType::GB200, &inventory, &[selected]).await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Missing);
}

#[tokio::test]
async fn switch_sma_and_bmc_do_not_inherit_compute_sku_requirements() {
    let target = GB200SwitchRFTarget::new(BmcAccess::default_stub(), None);
    for platform in [
        ServerType::GB200Switch,
        ServerType::GB300Switch,
        ServerType::VRNVL72Switch,
    ] {
        let result = compare(
            &target,
            platform,
            &inventory(&[("BMC", "1", ""), ("SMA", "2", "")]),
            &[
                entry("BMC_SKU-A", "1", "ignored", "BMC"),
                entry("SMA", "2", "ignored", "BMC"),
            ],
        )
        .await;
        assert!(
            result
                .iter()
                .all(|c| c.status == FirmwareMetadataStatus::Matched),
            "{platform:?}: {result:?}"
        );
    }
}

#[tokio::test]
async fn vr_switch_aliases_and_combined_cpld_versions_use_platform_rules() {
    let target = GB200SwitchRFTarget::new(BmcAccess::default_stub(), None);
    for (component, name, actual, expected) in [
        ("BMC", "MGX_FW_BMC_0", "1", "1"),
        ("SBIOS", "MGX_FW_CPU_0", "1", "1"),
        ("EROT", "MGX_FW_ERoT_BMC_0", "1", "1"),
        ("FPGA", "MGX_FW_FPGA_0", "1", "1"),
        ("SMA", "MGX_FW_NVSwitch_SMA_0", "1", "1"),
        (
            "CPLD",
            "CPLD_0",
            "CPLD000472_REV0006_CPLD000450_REV0009",
            "000472_REV0006_000450_REV0009",
        ),
    ] {
        let result = compare(
            &target,
            ServerType::VRNVL72Switch,
            &inventory(&[(name, actual, "")]),
            &[entry(component, expected, "ignored", "BMC")],
        )
        .await;
        assert_eq!(
            result[0].status,
            FirmwareMetadataStatus::Matched,
            "{component}: {result:?}"
        );
    }
}

#[tokio::test]
async fn split_switch_cpld_metadata_matches_split_nvue_instances() {
    let target = GB200SwitchRFTarget::new(BmcAccess::default_stub(), None);
    for platform in [
        ServerType::GB200Switch,
        ServerType::GB300Switch,
        ServerType::VRNVL72Switch,
    ] {
        let result = compare(
            &target,
            platform,
            &inventory(&[("CPLD1", "CPLD000472_REV0009", ""), ("CPLD2", "old", "")]),
            &[
                entry("CPLD1", "CPLD000472_REV0009", "", "BMC"),
                entry("CPLD2", "CPLD000450_REV0010", "", "BMC"),
            ],
        )
        .await;
        assert_eq!(
            result[0].status,
            FirmwareMetadataStatus::Matched,
            "{platform:?}: {result:?}"
        );
        assert_eq!(
            result[1].status,
            FirmwareMetadataStatus::Mismatched,
            "{platform:?}: {result:?}"
        );
        assert_eq!(result[0].installed[0].name, "CPLD1");
        assert_eq!(result[1].installed[0].name, "CPLD2");
    }
}

#[tokio::test]
async fn split_vr_cpld_metadata_uses_platform_splitter_for_combined_redfish_version() {
    let target = GB200SwitchRFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::VRNVL72Switch,
        &inventory(&[("CPLD_0", "CPLD000472_REV0009_CPLD000450_REV0010", "")]),
        &[
            entry("CPLD1", "CPLD000472_REV0009", "", "BMC"),
            entry("CPLD2", "CPLD000450_REV0010", "", "BMC"),
        ],
    )
    .await;
    assert!(
        result
            .iter()
            .all(|result| result.status == FirmwareMetadataStatus::Matched),
        "{result:?}"
    );
    assert_eq!(
        result[0].installed[0].version.as_deref(),
        Some("CPLD000472_REV0009")
    );
    assert_eq!(
        result[1].installed[0].version.as_deref(),
        Some("CPLD000450_REV0010")
    );
}

#[tokio::test]
async fn powershelf_metadata_does_not_require_sku() {
    let server = MockServer::start().await;
    let target = PowerShelfRFTarget::new(
        BmcAccess::mock_with_base_url(server.uri(), "powershelf"),
        None,
    );
    let result = compare(
        &target,
        ServerType::PowerShelf,
        &inventory(&[("PMC", "1", ""), ("PSU_0", "2", "")]),
        &[
            entry("PMC", "1", "ignored", "PMC"),
            entry("PSU", "2", "ignored", "PSU"),
        ],
    )
    .await;
    assert!(
        result
            .iter()
            .all(|c| c.status == FirmwareMetadataStatus::Matched),
        "{result:?}"
    );
    // Plain name matching needs no model or component-type probes.
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn hmc_scoped_bios_matches_every_cpu_inventory_instance() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let inventory = inventory(&[
        ("HGX_FW_CPU_0", "2.3b", ""),
        ("HGX_FW_CPU_1", "2.3b", ""),
        ("HGX_FW_BMC_0", "1", ""),
    ]);
    let result = compare(
        &target,
        ServerType::GB300,
        &inventory,
        &[
            FirmwareVersionMetadata {
                target: "supermicro_bios".to_owned(),
                ..entry("BIOS", "2.3b", "", "HMC")
            },
            // An unscoped BIOS bundle cannot see the HGX-only CPU inventory.
            entry("BIOS", "2.3b", "", "BIOS"),
        ],
    )
    .await;
    assert_eq!(
        result[0].status,
        FirmwareMetadataStatus::Matched,
        "{result:?}"
    );
    assert_eq!(result.len(), 3);
    assert_eq!(result[1].status, FirmwareMetadataStatus::Matched);
    assert_eq!(
        result[2].status,
        FirmwareMetadataStatus::Missing,
        "{result:?}"
    );
}

#[test]
fn instance_identity_names_numbered_components_only() {
    assert_eq!(instance_identity("HGX_GPU_1").as_deref(), Some("gpu1"));
    assert_eq!(instance_identity("FW_BMC_0").as_deref(), Some("bmc0"));
    assert_eq!(instance_identity("CPLD_0,0x1").as_deref(), Some("cpld0"));
    assert_eq!(instance_identity("BMC"), None);
    assert_eq!(instance_identity("CPLD-Backplane"), None);
}

#[tokio::test]
async fn matching_scope_keeps_original_bundle_identity_without_inventory() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let metadata = ["BIOS", "HMC"].map(|bundle| FirmwareVersionMetadata {
        matching_bundle: "HMC".into(),
        target: "supermicro_bios".into(),
        ..entry("BIOS", "2.3b", "", bundle)
    });
    let result = compare(&target, ServerType::GB300, &inventory(&[]), &metadata).await;
    assert_eq!(result.len(), 2);
    for (row, original) in result.iter().zip(&metadata) {
        assert_eq!(&row.metadata, original);
        assert_eq!(row.status, FirmwareMetadataStatus::Missing);
        assert!(row.installed.is_empty());
    }
}

#[tokio::test]
async fn absent_components_and_host_only_components_remain_distinct() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::GB200,
        &Map::new(),
        &[
            entry("BMC", "1", "", "BMC"),
            entry("CX7", "1", "", "CX7"),
            entry("BF3_NIC", "1", "", "BF3_NIC"),
            entry("LINKX", "1", "", "LINKX"),
        ],
    )
    .await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Missing);
    assert!(result[1..]
        .iter()
        .all(|c| c.status == FirmwareMetadataStatus::Unverified));
}

#[tokio::test]
async fn absent_version_is_unverified_not_a_mismatch() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::GB200,
        &inventory(&[("FW_BMC_0", "", "")]),
        &[entry("BMC", "1", "", "BMC")],
    )
    .await;
    assert_eq!(result[0].status, FirmwareMetadataStatus::Unverified);
}

#[tokio::test]
async fn unknown_manifest_version_or_empty_component_cannot_match_inventory() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::GB200,
        &inventory(&[("FW_BMC_0", "1", "")]),
        &[entry("BMC", "N/A", "", "BMC"), entry("", "1", "", "BMC")],
    )
    .await;
    assert!(result
        .iter()
        .all(|comparison| comparison.status == FirmwareMetadataStatus::Unverified));
}

#[tokio::test]
async fn lp30_vhmc_metadata_matches_hgx_inventory_from_bmc_bundle() {
    let target = GB200RFTarget::new(BmcAccess::default_stub(), None);
    let result = compare(
        &target,
        ServerType::LP30,
        &inventory(&[("HGX_FW_BMC_0", "1", "")]),
        &[entry("vHMC", "1", "ignored", "BMC")],
    )
    .await;
    assert_eq!(
        result[0].status,
        FirmwareMetadataStatus::Matched,
        "{result:?}"
    );
}
