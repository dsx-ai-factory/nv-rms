/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Adapt manifest metadata to the existing platform version/identifier methods.
//! No package parser or firmware update entrypoint participates in this path.

use std::collections::{BTreeMap, HashMap};

use serde_json::{json, Map, Value};

use super::{
    firmware_component_from_inventory, firmware_inventory_target_matches,
    firmware_versions_exactly_match, is_switch, package_version_is_unknown,
    switch_firmware_versions_match,
};
use crate::gb200_switch_rftarget::GB200SwitchRFTarget;
use crate::rf_target::RFTarget;
use crate::workflow::{
    FirmwareMetadataComparison, FirmwareMetadataStatus, FirmwareVersionMetadata, ServerType,
};

#[cfg(test)]
mod tests;

pub(super) async fn compare(
    target: &(dyn RFTarget + Send + Sync),
    server_type: ServerType,
    inventory: &Map<String, Value>,
    metadata: &[FirmwareVersionMetadata],
) -> Vec<FirmwareMetadataComparison> {
    // A component can be a candidate for several manifest variants. Probe its
    // identity only once, including unsuccessful probes, for this request.
    let mut identifiers: HashMap<&str, Option<String>> = HashMap::new();
    let mut comparisons = Vec::with_capacity(metadata.len());
    let mut candidates = BTreeMap::new();
    for entry in metadata {
        if entry.component.trim().is_empty() {
            comparisons.push(FirmwareMetadataComparison {
                metadata: entry.clone(),
                installed: Vec::new(),
                status: FirmwareMetadataStatus::Unverified,
                reason: "proposed manifest did not provide a component and usable version"
                    .to_owned(),
            });
            continue;
        }
        // A missing proposed version still needs instance resolution; otherwise
        // exact inventory selectors could hide it or report a nonexistent device.
        let unknown_proposed = package_version_is_unknown(&entry.version);
        let matching_entry = FirmwareVersionMetadata {
            version: if unknown_proposed {
                "metadata-only".to_owned()
            } else {
                entry.version.clone()
            },
            ..entry.clone()
        };
        let versions = version_dictionary(server_type, &matching_entry);
        let first_result = comparisons.len();
        let mut identified_other_variant = false;
        for (path, details) in inventory {
            let name = path.rsplit('/').next().unwrap_or(path);
            if !selected_instance(server_type, entry, path, name) {
                continue;
            }
            // This call applies each platform's name aliases and package scope.
            // A one-entry dictionary prevents one SOT row from shadowing another.
            let Some(mut expected) =
                component_version(target, server_type, &matching_entry, &versions, name).await
            else {
                continue;
            };
            if package_version_is_unknown(&expected) {
                continue;
            }
            let mut component = firmware_component_from_inventory(path.clone(), details.clone());
            candidates
                .entry(path.clone())
                .or_insert_with(|| (entry.clone(), component.clone()));
            let ambiguous = metadata.iter().any(|other| {
                other.bundle.eq_ignore_ascii_case(&entry.bundle)
                    && metadata_component_key(&other.component).split(':').next()
                        == metadata_component_key(&entry.component).split(':').next()
                    && !other.sku_id.eq_ignore_ascii_case(&entry.sku_id)
            });
            let generic_cpld = entry.component.eq_ignore_ascii_case("CPLD") && !ambiguous;
            if (target.is_fungible_component(name) && !generic_cpld) || ambiguous {
                let identifier = if let Some(identifier) = identifiers.get(path.as_str()) {
                    identifier.clone()
                } else {
                    let identifier = match reported_identifier(name, details).or_else(|| {
                        ambiguous
                            .then(|| {
                                details
                                    .get("SKU")
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|sku| !sku.is_empty())
                                    .map(str::to_owned)
                            })
                            .flatten()
                    }) {
                        Some(identifier) => Some(identifier),
                        None if !target.is_fungible_component(name) => {
                            chassis_sku(target, name, details).await
                        }
                        None => target.get_identifier_from_chassis(path).await,
                    }
                    .filter(|identifier| !identifier.trim().is_empty());
                    identifiers.insert(path, identifier.clone());
                    identifier
                };
                let Some(identifier) = identifier else {
                    comparisons.push(instance_result(
                        entry,
                        component,
                        FirmwareMetadataStatus::Unverified,
                        "hardware SKU/model could not be read; cannot select the manifest variant",
                    ));
                    continue;
                };
                let selected_version = if !target.is_fungible_component(name) {
                    identifier
                        .trim()
                        .eq_ignore_ascii_case(entry.sku_id.trim())
                        .then(|| expected.clone())
                } else {
                    target.get_version_sku(
                        &identifier.to_ascii_lowercase(),
                        &versions,
                        &name.to_ascii_lowercase(),
                    )
                };
                let Some(version) = selected_version else {
                    // A missing manifest SKU is insufficient evidence for a
                    // SKU-selected component, not evidence that it is absent.
                    if entry.sku_id.trim().is_empty() && needs_sku(name) {
                        comparisons.push(instance_result(entry, component, FirmwareMetadataStatus::Unverified,
                            "manifest does not provide the SKU needed to select this installed instance"));
                    }
                    identified_other_variant = true;
                    continue;
                };
                expected = version;
            }
            if is_switch(server_type)
                && GB200SwitchRFTarget::normalize_inventory_component(name) == "cpld"
            {
                if let (Some(instance), Some(actual)) = (
                    switch_cpld_instance(&entry.component),
                    component.version.as_deref(),
                ) {
                    // A SOT can list CPLD1/CPLD2 individually while Redfish reports
                    // CPLD_0's combined version. Reuse the platform's splitter on
                    // the installed value; the expected value still comes from SOT.
                    let installed_metadata = FirmwareVersionMetadata {
                        version: actual.to_ascii_uppercase().replace("CPLD", ""),
                        ..entry.clone()
                    };
                    component.version = target
                        .get_component_version(
                            &version_dictionary(server_type, &installed_metadata),
                            &instance,
                            None,
                        )
                        .await;
                }
            }
            let actual = component.version.as_deref().unwrap_or_default();
            let matched = if is_switch(server_type) {
                switch_firmware_versions_match(name, actual, &expected)
            } else {
                metadata_versions_match(name, actual, &expected)
            };
            let (status, reason) = if unknown_proposed {
                (
                    FirmwareMetadataStatus::Unverified,
                    "manifest did not provide a usable version",
                )
            } else if package_version_is_unknown(actual) {
                (
                    FirmwareMetadataStatus::Unverified,
                    "installed firmware inventory did not report a version",
                )
            } else if matched {
                (FirmwareMetadataStatus::Matched, "")
            } else {
                (
                    FirmwareMetadataStatus::Mismatched,
                    "installed version differs from proposed manifest",
                )
            };
            comparisons.push(instance_result(entry, component, status, reason));
        }
        if comparisons.len() == first_result && !identified_other_variant {
            let (status, reason) = if unknown_proposed {
                (
                    FirmwareMetadataStatus::Unverified,
                    "manifest did not provide a usable version",
                )
            } else if host_only_component(&entry.component) {
                (
                    FirmwareMetadataStatus::Unverified,
                    "no Redfish instance found; host-side inventory is required for this component",
                )
            } else {
                (FirmwareMetadataStatus::Missing,
                    "no installed component matched the manifest entry using platform identity rules")
            };
            comparisons.push(FirmwareMetadataComparison {
                metadata: entry.clone(),
                installed: Vec::new(),
                status,
                reason: reason.to_owned(),
            });
        }
    }
    for (path, (entry, installed)) in candidates {
        if !comparisons.iter().any(|row| {
            row.installed
                .iter()
                .any(|part| part.inventory_path.as_deref() == Some(&path))
        }) {
            comparisons.push(instance_result(
                &entry,
                installed,
                FirmwareMetadataStatus::Unverified,
                "installed hardware identity does not match any selected manifest variant",
            ));
        }
    }
    deduplicate_instances(comparisons)
}

async fn chassis_sku(
    target: &(dyn RFTarget + Send + Sync),
    name: &str,
    details: &Value,
) -> Option<String> {
    let mut paths: Vec<String> = details
        .get("RelatedItem")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|item| item.get("@odata.id").and_then(Value::as_str))
        .filter(|path| path.starts_with("/redfish/v1/Chassis/"))
        .map(str::to_owned)
        .collect();
    paths.push(format!(
        "/redfish/v1/Chassis/{}",
        name.replacen("FW_", "", 1)
    ));
    paths.sort();
    paths.dedup();
    for path in paths {
        let (ok, data) = target
            .target_access()
            .dispatch_request_full("GET", &path, None, None, 30, true, None)
            .await;
        if ok {
            if let Some(sku) = data
                .get("SKU")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|sku| !sku.is_empty())
            {
                return Some(sku.to_owned());
            }
        }
    }
    None
}

fn deduplicate_instances(rows: Vec<FirmwareMetadataComparison>) -> Vec<FirmwareMetadataComparison> {
    let mut result: Vec<FirmwareMetadataComparison> = Vec::new();
    for row in rows {
        let existing = row.installed.first().and_then(|installed| {
            result.iter_mut().find(|other| {
                other
                    .installed
                    .first()
                    .is_some_and(|part| part.inventory_path == installed.inventory_path)
                    && other
                        .metadata
                        .bundle
                        .eq_ignore_ascii_case(&row.metadata.bundle)
                    && instance_identity(&other.metadata.component)
                        == instance_identity(&row.metadata.component)
            })
        });
        if let Some(existing) = existing {
            if !metadata_versions_match(
                &row.metadata.component,
                &existing.metadata.version,
                &row.metadata.version,
            ) {
                existing.status = FirmwareMetadataStatus::Unverified;
                existing.reason = "multiple manifest variants match this instance but specify different versions; hardware identity is insufficient".to_owned();
                existing.metadata.version.clear();
            } else if existing.status != row.status {
                existing.status = FirmwareMetadataStatus::Unverified;
                existing.reason =
                    "manifest identity could not be verified consistently for this instance"
                        .to_owned();
            }
        } else {
            result.push(row);
        }
    }
    result
}

fn instance_result(
    entry: &FirmwareVersionMetadata,
    installed: crate::workflow::FirmwareComponent,
    status: FirmwareMetadataStatus,
    reason: &str,
) -> FirmwareMetadataComparison {
    FirmwareMetadataComparison {
        metadata: entry.clone(),
        installed: vec![installed],
        status,
        reason: reason.to_owned(),
    }
}

async fn component_version(
    target: &(dyn RFTarget + Send + Sync),
    server_type: ServerType,
    entry: &FirmwareVersionMetadata,
    versions: &Value,
    name: &str,
) -> Option<String> {
    // NIC firmware and NIC SMA/ERoT/NVConfig are separate components. In
    // particular, the broad CX9 -> FW_CX alias must not select those auxiliaries.
    let category = entry
        .component
        .split(['_', ':', ','])
        .next()
        .unwrap_or_default();
    if ["CX7", "CX8", "CX9"]
        .iter()
        .any(|cx| category.eq_ignore_ascii_case(cx))
    {
        let name = name.to_ascii_uppercase();
        if ["SMA", "EROT", "NVCONFIG"]
            .iter()
            .any(|suffix| name.contains(suffix))
        {
            return None;
        }
        let tokens: Vec<_> = name.split(['_', '-', '/']).collect();
        let matches = tokens
            .iter()
            .any(|token| token.eq_ignore_ascii_case(category))
            || (server_type == ServerType::VRNVL72
                && category.eq_ignore_ascii_case("CX9")
                && tokens.contains(&"CX"));
        return matches.then(|| entry.version.clone());
    }
    target.get_component_version(versions, name, None).await
}

// Comparison-only normalization: do not change package verification or flashing.
fn metadata_versions_match(name: &str, actual: &str, expected: &str) -> bool {
    if firmware_versions_exactly_match(actual, expected) {
        return true;
    }
    let name = name.to_ascii_lowercase();
    if name.contains("cpld") {
        let hex = |value: &str| -> Option<Vec<u8>> {
            value
                .split_whitespace()
                .map(|part| u8::from_str_radix(part.strip_prefix("0x")?, 16).ok())
                .collect()
        };
        let decimal = |value: &str| -> Option<Vec<u8>> {
            value
                .trim()
                .split(['.', '_', '-'])
                .map(|part| part.parse().ok())
                .collect()
        };
        if let (Some(bytes), Some(segments)) = (hex(actual), decimal(expected)) {
            return !bytes.is_empty() && bytes == segments;
        }
        if let (Some(bytes), Some(segments)) = (hex(expected), decimal(actual)) {
            return !bytes.is_empty() && bytes == segments;
        }
    }
    if name.contains("cpld") || name.contains("erot") {
        let normalize = |value: &str| value.trim().to_ascii_lowercase().replace(['-', '_'], ".");
        return normalize(actual) == normalize(expected);
    }
    false
}

fn needs_sku(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.contains("gpu") || name.contains("sma")
}

fn reported_identifier(name: &str, details: &Value) -> Option<String> {
    // Let the platform resolve model-based identities, including its model
    // normalization (for example, CPLD chassis model BP -> Backplane).
    if !needs_sku(name) {
        return None;
    }
    details
        .get("SKU")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn version_dictionary(server_type: ServerType, entry: &FirmwareVersionMetadata) -> Value {
    // The keys carry platform/package context only; they are not filenames and
    // no artifact is read. (The power shelf matcher still checks whether the key
    // names a tar file; no such file is expected to exist.) Expected versions always come from
    // the caller.
    let bundle = if entry.matching_bundle.is_empty() {
        &entry.bundle
    } else {
        &entry.matching_bundle
    };
    let package = match server_type {
        ServerType::GB200Switch => "GB200",
        ServerType::GB300Switch => "GB300",
        ServerType::VRNVL72Switch => "VRNVL72",
        _ if bundle.to_ascii_uppercase().contains("HMC")
            || bundle.to_ascii_uppercase().contains("HGX")
            || (bundle.is_empty() && entry.target.to_ascii_uppercase().contains("HGX")) =>
        {
            "HGX"
        }
        _ => "manifest",
    };
    // Package dictionaries store all split switch CPLDs under one CPLD key.
    // Per-instance selection is handled separately before consulting the matcher.
    let component = if is_switch(server_type) && switch_cpld_instance(&entry.component).is_some() {
        "CPLD".to_owned()
    } else {
        metadata_component_key(&entry.component)
    };
    json!({package: {component: [entry.version, entry.sku_id.to_ascii_lowercase()]}})
}

fn metadata_component_key(component: &str) -> String {
    // Exported SOT labels use CATEGORY_variant; PLDM uses CATEGORY:variant.
    // Preserve the variant text for the existing SMA/model matching methods.
    let component = component.trim();
    if component.contains(':') || component.contains(',') {
        return component.to_owned();
    }
    let (category, variant) = component.split_once('_').unwrap_or((component, ""));
    let category = match category.to_ascii_uppercase().as_str() {
        "BIOS" | "CPU" => "SBIOS",
        _ => category,
    };
    format!("{category}:{variant}")
}

fn selected_instance(
    server_type: ServerType,
    entry: &FirmwareVersionMetadata,
    path: &str,
    name: &str,
) -> bool {
    if entry
        .target
        .to_ascii_lowercase()
        .contains("/updateservice/firmwareinventory/")
        && !entry
            .target
            .trim_end_matches('/')
            .eq_ignore_ascii_case(path.trim_end_matches('/'))
    {
        return false;
    }
    if is_switch(server_type) {
        if let Some(instance) = switch_cpld_instance(&entry.component) {
            return firmware_inventory_target_matches(server_type, &instance, path);
        }
    }
    match (instance_identity(&entry.component), instance_identity(name)) {
        (Some(expected), Some(actual)) => expected == actual,
        (Some(_), None) => false,
        _ => true,
    }
}

fn switch_cpld_instance(component: &str) -> Option<String> {
    instance_identity(component).filter(|instance| instance.starts_with("cpld"))
}

/// Return the normalized instance identity of a component name, such as
/// `gpu1` for `HGX_GPU_1`, or `None` when the name carries no instance number.
///
/// RMS plan selection and inventory comparison share this function so both
/// agree on which instances an entry refers to.
pub fn instance_identity(component: &str) -> Option<String> {
    let component = component.split([',', ':']).next().unwrap_or(component);
    let normalized: String = component
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_lowercase)
        .collect();
    let normalized = normalized
        .strip_prefix("hgxfw")
        .or_else(|| normalized.strip_prefix("hgx"))
        .or_else(|| normalized.strip_prefix("mgxfw"))
        .or_else(|| normalized.strip_prefix("mgx"))
        .or_else(|| normalized.strip_prefix("fw"))
        .unwrap_or(&normalized);
    [
        "pcieswitchconfig",
        "inforomgpu",
        "erotfpga",
        "erotbmc",
        "erotcpu",
        "hgxbmc",
        "fpga",
        "cpld",
        "bmc",
        "hmc",
        "cpu",
        "gpu",
    ]
    .iter()
    .find_map(|prefix| {
        let instance = normalized.strip_prefix(prefix)?;
        (!instance.is_empty() && instance.bytes().all(|b| b.is_ascii_digit()))
            .then(|| format!("{prefix}{instance}"))
    })
}

fn host_only_component(component: &str) -> bool {
    let category = component.split([',', ':', '_']).next().unwrap_or(component);
    ["CX7", "CX8", "BF3", "LINKX"]
        .iter()
        .any(|name| category.eq_ignore_ascii_case(name))
}
