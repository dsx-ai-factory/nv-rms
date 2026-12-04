// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Firmware objects select files; NVFWUPD owns package parsing and matching.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use futures::StreamExt;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use super::{
    FIRMWARE_MANIFEST_COMPARE_CONCURRENCY, Node, NodeType, RackManagerServiceImpl, artifacts,
    build_ephemeral_inventory_node, comparison_selection, plan, resolve_component_filter_selectors,
    resolve_node_info, rm, selection_for_node_type,
};

type Outcome = (usize, String, Result<rm::NodePldmComparison, String>);

impl RackManagerServiceImpl {
    pub(crate) async fn handle_compare_firmware_object_by_pldm(
        &self,
        req: Request<rm::CompareFirmwareObjectByPldmRequest>,
    ) -> Result<Response<rm::CompareFirmwareObjectByPldmResponse>, Status> {
        let request = req.into_inner();
        let (manifest, object_id, stored_cache) = self
            .comparison_manifest(&request.config_json, &request.object_id)
            .await?;
        let channel = plan::resolve_channel(&manifest, &request.firmware_type)
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let filters = resolve_component_filter_selectors(
            &request.component_filters,
            &request.node_descriptor_component_filters,
        )
        .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let nodes = request.nodes.map(|set| set.nodes).unwrap_or_default();
        let total = nodes.len();
        if total == 0 {
            return Ok(Response::new(build_response(object_id, 0, Vec::new())));
        }

        tokio::fs::create_dir_all(&self.firmware_dir)
            .await
            .map_err(|error| {
                Status::internal(format!("cannot create comparison cache: {error}"))
            })?;
        let root = self.firmware_dir.clone();
        let scratch = tokio::task::spawn_blocking(move || {
            tempfile::Builder::new()
                .prefix("pldm-comparison-")
                .tempdir_in(root)
        })
        .await
        .map_err(|error| Status::internal(error.to_string()))?
        .map_err(|error| Status::internal(error.to_string()))?;
        // Request-local reuse also caches download failures. Stored caches are
        // validated against preparation and hash policy; dropping the request removes scratch.
        let mut downloaded: HashMap<String, Result<PathBuf, String>> = HashMap::new();
        let mut outcomes = Vec::new();
        let mut ready = Vec::new();
        let preparation_started = std::time::Instant::now();
        for (index, info) in nodes.iter().enumerate() {
            let prepared = async {
                let node_type = resolve_node_info(info).map_err(|error| error.to_string())?;
                let selection = selection_for_node_type(&filters, &[], node_type)
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| {
                        format!(
                            "node type {} is excluded by component filters",
                            node_type.as_str()
                        )
                    })?;
                let (selection, selectors) = comparison_selection::resolve(
                    node_type,
                    selection,
                    self.hardware_profiles.resolve_request(node_type),
                );
                let packages = plan::pldm_comparison_artifacts(
                    &manifest,
                    node_type,
                    &channel,
                    &selection,
                    self.hardware_profiles.resolve_request(node_type),
                )
                .map_err(|error| error.to_string())?;
                let node = build_ephemeral_inventory_node(
                    info,
                    node_type,
                    &self.hardware_profiles,
                    self.insecure_bmc,
                )
                .map_err(|error| error.message)?;
                let mut files = Vec::new();
                for artifact in packages {
                    if !downloaded.contains_key(&artifact.id) {
                        let result = self
                            .materialize_pldm_comparison_package(
                                &artifact,
                                scratch.path(),
                                stored_cache.as_ref(),
                            )
                            .await;
                        downloaded.insert(artifact.id.clone(), result);
                    }
                    files.push(
                        downloaded
                            .get(&artifact.id)
                            .expect("inserted above")
                            .as_ref()
                            .map_err(Clone::clone)?
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
                Ok((node, files, selectors))
            }
            .await;
            match prepared {
                Ok((node, files, selectors)) => {
                    ready.push((index, info.node_id.clone(), node, files, selectors))
                }
                Err(error) => outcomes.push((index, info.node_id.clone(), Err(error))),
            }
        }

        tracing::debug!(
            elapsed_ms = preparation_started.elapsed().as_millis() as u64,
            artifacts = downloaded.len(),
            nodes = ready.len(),
            "PLDM comparison packages prepared"
        );

        let fetched: Vec<Outcome> = futures::stream::iter(ready.into_iter().map(
            |(index, node_id, node, files, selectors)| async move {
                let result = async {
                    if node.node_type() != NodeType::SwitchVrnvl72Nvidia {
                        self.initialize_nvue_client(node.nvue_client(), None)
                            .await
                            .map_err(|error| error.message)?;
                    }
                    let comparison_started = std::time::Instant::now();
                    let summary = node
                        .compare_firmware_packages(&files)
                        .await
                        .map_err(|error| error.message)?;
                    tracing::debug!(%node_id, elapsed_ms = comparison_started.elapsed().as_millis() as u64,
                        "PLDM comparison device read and package matching completed");
                    // Keep native statuses and booleans, including matched=true with
                    // unverified rows. Do not reinterpret this as SOT compliance.
                    let mut details = serde_json::from_value(summary.details)
                        .map_err(|error| format!("invalid package comparison details: {error}"))?;
                    filter_details(node.node_type(), &mut details, &selectors)?;
                    Ok(rm::NodePldmComparison {
                        node_id: node_id.clone(),
                        matched: if selectors.is_empty() {
                            summary.matched
                        } else {
                            details.mismatches.is_empty()
                        },
                        details: Some(details),
                    })
                }
                .await;
                (index, node_id, result)
            },
        ))
        .buffer_unordered(FIRMWARE_MANIFEST_COMPARE_CONCURRENCY)
        .collect()
        .await;
        outcomes.extend(fetched);
        Ok(Response::new(build_response(object_id, total, outcomes)))
    }

    async fn materialize_pldm_comparison_package(
        &self,
        artifact: &artifacts::Artifact,
        scratch: &Path,
        stored_cache: Option<&artifacts::ComparisonCache>,
    ) -> Result<PathBuf, String> {
        if let Some(cache) = stored_cache
            && let Some(path) = artifact
                .prepared_comparison_cache(cache, self.artifact_require_sha256)
                .await
        {
            tracing::debug!(artifact_id = %artifact.id, "PLDM comparison reusing cached package");
            return Ok(path);
        }
        tracing::debug!(artifact_id = %artifact.id, "PLDM comparison materializing package");
        artifacts::materialize(
            std::slice::from_ref(artifact),
            scratch,
            None,
            self.artifact_require_sha256,
            &self.artifact_download_policy,
            &CancellationToken::new(),
            None,
        )
        .await
        .map_err(|error| error.to_string())?;
        artifact.cache_path(scratch)
    }
}

fn filter_details(
    node_type: NodeType,
    details: &mut rm::PldmComparisonDetails,
    selectors: &[comparison_selection::Selector],
) -> Result<(), String> {
    if selectors.is_empty() {
        return Ok(());
    }
    for selector in selectors {
        if !details
            .components
            .iter()
            .any(|row| selector.matches(node_type, &row.name, &row.inventory_path))
        {
            return Err(comparison_selection::unknown_ap_error(
                &selector.name,
                details.components.iter().map(|row| row.name.clone()),
            ));
        }
    }
    details.components.retain(|row| {
        selectors
            .iter()
            .any(|selector| selector.matches(node_type, &row.name, &row.inventory_path))
    });
    details.mismatches = details
        .components
        .iter()
        .filter(|row| row.status == "mismatched")
        .cloned()
        .collect();
    details.comparable_components = details
        .components
        .iter()
        .filter(|row| row.status != "unverified")
        .count() as u32;
    details.all_targets_matched = !details.components.is_empty()
        && details.package_parse_errors.is_empty()
        && details.components.iter().all(|row| row.status == "matched");
    details.status = if !details.mismatches.is_empty() {
        "mismatch"
    } else if details.comparable_components == 0 {
        "unverified"
    } else {
        "matched"
    }
    .into();
    Ok(())
}

fn build_response(
    object_id: String,
    total: usize,
    mut outcomes: Vec<Outcome>,
) -> rm::CompareFirmwareObjectByPldmResponse {
    outcomes.sort_by_key(|(index, _, _)| *index);
    let mut nodes = Vec::new();
    let mut node_results = Vec::new();
    for (_, node_id, outcome) in outcomes {
        let (status, error_message) = match outcome {
            Ok(comparison) => {
                nodes.push(comparison);
                (rm::ReturnCode::Success, String::new())
            }
            Err(error) => (rm::ReturnCode::Failure, error),
        };
        node_results.push(rm::NodeOperationResult {
            node_id,
            status: status.into(),
            error_message,
        });
    }
    let succeeded = nodes.len();
    let all_succeeded = total > 0 && succeeded == total;
    rm::CompareFirmwareObjectByPldmResponse {
        response: Some(rm::NodeBatchResponse {
            status: if all_succeeded {
                rm::ReturnCode::Success
            } else {
                rm::ReturnCode::Failure
            }
            .into(),
            message: format!("PLDM comparison completed for {succeeded}/{total} nodes"),
            node_results,
            job_id: String::new(),
            stats: Some(rm::NodeOperationStats {
                total_nodes: total as u32,
                successful_nodes: succeeded as u32,
                failed_nodes: (total - succeeded) as u32,
            }),
        }),
        object_id,
        matched: all_succeeded && nodes.iter().all(|node| node.matched),
        nodes,
    }
}

#[cfg(test)]
mod tests;
