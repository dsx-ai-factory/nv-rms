// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test]
async fn prepared_cache_reuse_preserves_digest_policy_and_artifact_identity() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let mut location: super::super::manifest::Location =
        serde_json::from_value(serde_json::json!({
            "Location": "https://example.test/prepared.fwpkg", "LocationType": "HTTPS"
        }))
        .unwrap();
    let artifact =
        artifacts::Artifact::from_location("revision", "test".into(), &location).unwrap();
    let path = artifact.cache_path(root.path()).unwrap();
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&path, b"prepared").await.unwrap();
    let mut cache = artifacts::ComparisonCache {
        root: root.path().into(),
        ready_artifacts: Default::default(),
    };
    assert!(
        artifact
            .prepared_comparison_cache(&cache, false)
            .await
            .is_none()
    );
    cache.ready_artifacts.insert(artifact.id.clone());
    assert_eq!(
        artifact.prepared_comparison_cache(&cache, false).await,
        Some(path.clone())
    );
    assert!(
        artifact
            .prepared_comparison_cache(&cache, true)
            .await
            .is_none()
    );
    let other =
        artifacts::Artifact::from_location("other-revision", "test".into(), &location).unwrap();
    assert!(
        other
            .prepared_comparison_cache(&cache, false)
            .await
            .is_none()
    );
    for digest in [
        "invalid".to_owned(),
        format!("{:x}", Sha256::digest(b"wrong")),
    ] {
        location.sha256 = Some(digest);
        let hashed =
            artifacts::Artifact::from_location("revision", "test".into(), &location).unwrap();
        assert!(
            hashed
                .prepared_comparison_cache(&cache, false)
                .await
                .is_none()
        );
    }
    location.sha256 = Some(format!("{:x}", Sha256::digest(b"prepared")));
    let hashed = artifacts::Artifact::from_location("revision", "test".into(), &location).unwrap();
    assert_eq!(
        hashed.prepared_comparison_cache(&cache, true).await,
        Some(path.clone())
    );
    tokio::fs::remove_file(path).await.unwrap();
    assert!(
        artifact
            .prepared_comparison_cache(&cache, false)
            .await
            .is_none()
    );
}

fn entry(version: &str) -> FirmwareManifestExpectation {
    FirmwareManifestExpectation {
        component: "GPU".into(),
        version: version.into(),
        bundle: "HMC".into(),
        target: "/redfish/v1/Chassis/HGX_Chassis_0".into(),
        ..Default::default()
    }
}

fn package(sku: &str, version: &str) -> GpuPackageVersion {
    GpuPackageVersion {
        sku_id: sku.into(),
        version: version.into(),
    }
}

#[test]
fn gpu_package_resolution_preserves_sot_versions_and_bundle_scope() {
    let bmc = FirmwareManifestExpectation {
        component: "BMC".into(),
        version: "bmc".into(),
        bundle: "BMC".into(),
        ..Default::default()
    };
    let rows = resolve_gpu_expectations(
        &[entry("1E"), entry("1F"), entry("1E"), bmc.clone()],
        "hmc",
        &[
            package("0xA2020000", "1f"),
            package("0xa3030000", "1F"),
            package("0xa1010000", "1E"),
        ],
    )
    .unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.contains(&bmc));
    let gpu = rows
        .iter()
        .find(|entry| entry.sku_id == "0xa2020000")
        .unwrap();
    assert_eq!(gpu.version, "1F");
    assert_eq!(gpu.bundle, "HMC");
    assert_eq!(gpu.target, entry("1F").target);
}

#[test]
fn incomplete_or_conflicting_package_identity_is_not_used() {
    for packages in [
        vec![],
        vec![package("a", "1E")],
        vec![package("a", "wrong")],
        vec![package("a", "1E"), package("a", "1F")],
        vec![package("", "1E"), package("b", "1F")],
    ] {
        assert!(resolve_gpu_expectations(&[entry("1E"), entry("1F")], "HMC", &packages).is_err());
    }
}

#[test]
fn explicit_skus_are_preserved_and_unknown_sot_versions_are_rejected() {
    let explicit = FirmwareManifestExpectation {
        sku_id: "known".into(),
        ..entry("original")
    };
    let rows = resolve_gpu_expectations(
        &[entry("1F"), explicit.clone()],
        "HMC",
        &[package("a", "1F")],
    )
    .unwrap();
    assert!(rows.contains(&explicit));
    assert!(resolve_gpu_expectations(&[entry("")], "HMC", &[package("a", "1F")]).is_err());
}

#[tokio::test]
async fn cached_package_requires_matching_sha256() {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir().unwrap();
    let mut location = serde_json::from_value(serde_json::json!({
        "Location": "https://example.test/a.fwpkg",
        "LocationType": "HTTPS",
        "Sha256": format!("{:x}", Sha256::digest(b"good"))
    }))
    .unwrap();
    let artifact =
        artifacts::Artifact::from_location("revision", "test".into(), &location).unwrap();
    let path = artifact.cache_path(root.path()).unwrap();
    tokio::fs::create_dir_all(path.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&path, b"bad").await.unwrap();
    assert!(
        artifact
            .verified_comparison_cache(root.path())
            .await
            .is_none()
    );
    tokio::fs::write(&path, b"good").await.unwrap();
    assert_eq!(
        artifact.verified_comparison_cache(root.path()).await,
        Some(path)
    );
    for digest in [None, Some("invalid".to_owned())] {
        location.sha256 = digest;
        let artifact =
            artifacts::Artifact::from_location("revision", "test".into(), &location).unwrap();
        assert!(
            artifact
                .verified_comparison_cache(root.path())
                .await
                .is_none()
        );
    }
}
