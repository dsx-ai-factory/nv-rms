// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use wiremock::MockServer;

fn lp30_nodes(port: u16) -> NodeSet {
    NodeSet {
        nodes: vec![NodeInfo {
            r#type: None,
            node_descriptor: Some(node_descriptor("compute", "nvidia", "lp30")),
            ..compute_node("lp30-01", "rack-01", port)
        }],
    }
}

fn bmc_catalog(package: &Path) -> String {
    firmware_object_release_catalog_json(
        "LPX30",
        serde_json::json!([{
            "Type": "Compute Tray",
            "Components": {"Firmware": [{
                "Component": "BMC",
                "SubComponents": [
                    {"Component": "BMC", "Version": "1.0"},
                    {"Component": "vHMC", "Version": "2.1"}
                ],
                "Locations": [{"Location": package, "LocationType": "File", "Type": ""}]
            }]}
        }]),
    )
}

async fn assert_read_only(bmc: &MockServer) {
    let requests = bmc.received_requests().await.unwrap();
    assert!(!requests.is_empty());
    assert!(
        requests
            .iter()
            .all(|r| r.method == wiremock::http::Method::Get)
    );
}

#[tokio::test]
async fn manifest_compares_bmc_and_vhmc_without_a_package() -> Result<(), Box<dyn std::error::Error>>
{
    let bmc = MockServer::start().await;
    let https = WiremockHttpsProxy::start(*bmc.address()).await;
    mount_switch_bmc_inventory(&bmc, &[("FW_BMC_0", "1.0"), ("HGX_FW_BMC_0", "2.0")]).await;
    let (server, mut client) = start_server().await;
    let missing_package = server.firmware_dir.path().join("LPX30-BMC.fwpkg");

    let result = client
        .compare_firmware_object(CompareFirmwareObjectRequest {
            config_json: bmc_catalog(&missing_package),
            nodes: Some(lp30_nodes(https.port())),
            ..Default::default()
        })
        .await?
        .into_inner();

    let response = batch_response(&result.response);
    assert_eq!(response.status, ReturnCode::Success as i32, "{response:?}");
    assert!(!result.matches_manifest);
    let rows = &result.nodes[0].components;
    assert_eq!(rows.len(), 2, "{rows:?}");
    for (component, inventory, installed, proposed, status) in [
        (
            "BMC",
            "FW_BMC_0",
            "1.0",
            "1.0",
            FirmwareComparisonStatus::Matched,
        ),
        (
            "vHMC",
            "HGX_FW_BMC_0",
            "2.0",
            "2.1",
            FirmwareComparisonStatus::Mismatched,
        ),
    ] {
        let row = rows.iter().find(|r| r.component == component).unwrap();
        assert_eq!(row.installed_component, inventory);
        assert_eq!(row.installed_version, installed);
        assert_eq!(row.proposed_version, proposed);
        assert_eq!(row.status, status as i32);
    }
    assert_read_only(&bmc).await;
    Ok(())
}

#[tokio::test]
async fn pldm_compares_vhmc_from_the_package_not_the_manifest()
-> Result<(), Box<dyn std::error::Error>> {
    compare_vhmc_package(false).await
}

#[tokio::test]
async fn pldm_compares_gzipped_firmware_package() -> Result<(), Box<dyn std::error::Error>> {
    compare_vhmc_package(true).await
}

async fn compare_vhmc_package(gzip: bool) -> Result<(), Box<dyn std::error::Error>> {
    let bmc = MockServer::start().await;
    let https = WiremockHttpsProxy::start(*bmc.address()).await;
    mount_switch_bmc_inventory(&bmc, &[("FW_BMC_0", "1.0"), ("HGX_FW_BMC_0", "2.0")]).await;
    let (server, mut client) = start_server().await;
    let package = server.firmware_dir.path().join("LPX30-BMC.fwpkg");
    let source = if gzip {
        package.with_extension("fwpkg.gz")
    } else {
        package.clone()
    };
    let request = CompareFirmwareObjectByPldmRequest {
        config_json: bmc_catalog(&source),
        nodes: Some(lp30_nodes(https.port())),
        ..Default::default()
    };

    for (version, status, matched) in [("2.0", "matched", true), ("2.2", "mismatched", false)] {
        write_synthetic_fwpkg(&package, b"vHMC", version.as_bytes());
        if gzip {
            use std::io::Write;
            let mut encoder = flate2::write::GzEncoder::new(
                std::fs::File::create(&source)?,
                flate2::Compression::fast(),
            );
            encoder.write_all(&std::fs::read(&package)?)?;
            encoder.finish()?;
            std::fs::remove_file(&package)?;
        }
        let result = client
            .compare_firmware_object_by_pldm(request.clone())
            .await?
            .into_inner();

        let response = batch_response(&result.response);
        assert_eq!(response.status, ReturnCode::Success as i32, "{response:?}");
        assert_eq!(result.matched, matched);
        let details = result.nodes[0].details.as_ref().unwrap();
        let vhmc = details
            .components
            .iter()
            .find(|r| r.name == "HGX_FW_BMC_0")
            .unwrap();
        assert_eq!(vhmc.system_version, "2.0");
        assert_eq!(vhmc.package_version, version);
        assert_eq!(vhmc.status, status);
        // The vHMC-only package cannot prove the ordinary BMC's version.
        let bmc = details
            .components
            .iter()
            .find(|r| r.name == "FW_BMC_0")
            .unwrap();
        assert_eq!(bmc.status, "unverified");
    }
    assert_read_only(&bmc).await;
    Ok(())
}
