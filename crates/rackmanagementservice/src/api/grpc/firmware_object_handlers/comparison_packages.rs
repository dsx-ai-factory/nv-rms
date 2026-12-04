// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Recover sanitized GPU applicability from the selected package, never from
//! the installed version. Expected versions remain constrained by the SOT.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use nvfwupd::pldm::{GpuPackageVersion, gpu_package_versions};
use tokio_util::sync::CancellationToken;

use super::{
    FirmwareManifest, FirmwareManifestExpectation, Node, PreparedFirmwareComparison,
    RackManagerServiceImpl, artifacts, firmware_versions_match, plan,
};

fn unscoped_gpu(entry: &FirmwareManifestExpectation) -> bool {
    entry.component.eq_ignore_ascii_case("GPU") && entry.sku_id.trim().is_empty()
}

impl RackManagerServiceImpl {
    pub(super) async fn resolve_comparison_gpu_packages(
        &self,
        ready: &mut [PreparedFirmwareComparison],
        manifest: &FirmwareManifest,
        channel: &str,
        stored_cache: Option<&artifacts::ComparisonCache>,
    ) {
        // Per-request reuse includes failures, avoiding repeated downloads and
        // parses for every node in a rack. Process packages serially to bound I/O.
        let mut parsed = HashMap::new();
        for prepared in ready {
            let bundles: BTreeSet<_> = prepared
                .expectations
                .iter()
                .filter(|entry| unscoped_gpu(entry))
                .map(|entry| entry.bundle.to_ascii_lowercase())
                .collect();
            for bundle in bundles {
                let result = async {
                    let artifacts = plan::gpu_comparison_artifacts(
                        manifest,
                        prepared.node.node_type(),
                        channel,
                        &bundle,
                        self.hardware_profiles
                            .resolve_request(prepared.node.node_type()),
                    )
                    .map_err(|error| error.to_string())?;
                    let mut versions = Vec::new();
                    for artifact in artifacts {
                        if !parsed.contains_key(&artifact.id) {
                            let result = self
                                .read_comparison_gpu_package(&artifact, stored_cache)
                                .await;
                            parsed.insert(artifact.id.clone(), result);
                        }
                        versions.extend(
                            parsed
                                .get(&artifact.id)
                                .expect("inserted above")
                                .as_ref()
                                .map_err(Clone::clone)?
                                .iter()
                                .cloned(),
                        );
                    }
                    resolve_gpu_expectations(&prepared.expectations, &bundle, &versions)
                }
                .await;
                match result {
                    Ok(resolved) => prepared.expectations = resolved,
                    Err(reason) => {
                        prepared.gpu_resolution_errors.insert(bundle, reason);
                    }
                }
            }
        }
    }

    async fn read_comparison_gpu_package(
        &self,
        artifact: &artifacts::Artifact,
        stored_cache: Option<&artifacts::ComparisonCache>,
    ) -> Result<Vec<GpuPackageVersion>, String> {
        if let Some(cache) = stored_cache
            && let Some(path) = artifact
                .prepared_comparison_cache(cache, self.artifact_require_sha256)
                .await
        {
            return gpu_package_versions(&path.to_string_lossy()).await;
        }
        tokio::fs::create_dir_all(&self.firmware_dir)
            .await
            .map_err(|error| error.to_string())?;
        let root = self.firmware_dir.clone();
        // Request-owned scratch files are removed on completion, errors, and
        // dropped requests. Stored object caches are never modified here.
        let scratch = tokio::task::spawn_blocking(move || {
            tempfile::Builder::new()
                .prefix("comparison-package-")
                .tempdir_in(root)
        })
        .await
        .map_err(|error| error.to_string())?
        .map_err(|error| error.to_string())?;
        artifacts::materialize(
            std::slice::from_ref(artifact),
            scratch.path(),
            None,
            self.artifact_require_sha256,
            &self.artifact_download_policy,
            &CancellationToken::new(),
            None,
        )
        .await
        .map_err(|error| error.to_string())?;
        let path = artifact.cache_path(scratch.path())?;
        gpu_package_versions(&path.to_string_lossy()).await
    }
}

fn resolve_gpu_expectations(
    expectations: &[FirmwareManifestExpectation],
    bundle: &str,
    package_versions: &[GpuPackageVersion],
) -> Result<Vec<FirmwareManifestExpectation>, String> {
    let selected: Vec<_> = expectations
        .iter()
        .filter(|entry| unscoped_gpu(entry) && entry.bundle.eq_ignore_ascii_case(bundle))
        .collect();
    let mut by_sku = BTreeMap::new();
    for package in package_versions {
        if package.sku_id.trim().is_empty() || package.version.trim().is_empty() {
            return Err("package is missing GPU SKU/version metadata".to_owned());
        }
        let Some(expected) = selected
            .iter()
            .find(|entry| firmware_versions_match(&entry.version, &package.version))
        else {
            return Err(
                "GPU package versions disagree with the selected SOT candidates".to_owned(),
            );
        };
        let sku = package.sku_id.trim().to_ascii_lowercase();
        if let Some(existing) = by_sku.insert(sku, expected.version.as_str())
            && !firmware_versions_match(existing, &expected.version)
        {
            return Err("GPU packages specify conflicting versions for the same SKU".to_owned());
        }
    }
    if selected.iter().any(|entry| {
        entry.version.trim().is_empty()
            || !by_sku
                .values()
                .any(|version| firmware_versions_match(version, &entry.version))
    }) {
        return Err("package metadata does not cover every selected SOT GPU version".to_owned());
    }
    let mut result: Vec<_> = expectations
        .iter()
        .filter(|entry| !(unscoped_gpu(entry) && entry.bundle.eq_ignore_ascii_case(bundle)))
        .cloned()
        .collect();
    // Preserve bundle and target scope while replacing alternatives with their
    // hardware-selected identities. Do not choose based on the installed version.
    for entry in selected {
        for (sku, version) in &by_sku {
            if firmware_versions_match(version, &entry.version) {
                let resolved = FirmwareManifestExpectation {
                    sku_id: sku.clone(),
                    ..entry.clone()
                };
                if !result.contains(&resolved) {
                    result.push(resolved);
                }
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests;
