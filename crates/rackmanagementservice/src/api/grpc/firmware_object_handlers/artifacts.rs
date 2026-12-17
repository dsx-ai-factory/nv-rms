// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Artifact identity and materialization, shared by stored and inline objects.

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{FirmwareManifest, filename_from_location, manifest, nonempty};
use crate::api::grpc::artifact_download::{
    ArtifactDownload, ArtifactDownloadPolicy, ArtifactError, ArtifactSha256,
    build_artifact_http_client, download_artifact, file_sha256, gzip, is_valid_sha256_hex,
};
use crate::api::grpc::firmware_artifact_paths::{artifact_cache_path, redact_location_for_logging};

const DOWNLOAD_CONCURRENCY: usize = 8;
// Bump only for incompatible changes to the persisted catalog/identity contract,
// with an explicit migration or rejection policy for previous versions.
pub(super) const CATALOG_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub(super) enum Preparation {
    Preparing,
    Ready,
    Failed { message: String },
}

/// Only preparation results are persisted. Hardware targets are always resolved
/// from the original manifest for the requested canonical NodeType.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct ArtifactCatalog {
    /// RMS storage format, not the input manifest's schema or firmware version.
    /// Objects without this marker, and unsupported versions, are rejected.
    pub(super) format_version: u32,
    pub(super) revision: String,
    pub(super) preparation: Preparation,
    pub(super) ready_artifacts: HashSet<String>,
}

/// Snapshot of a prepared object's cache, validated against its manifest.
pub(super) struct ComparisonCache {
    pub(super) root: PathBuf,
    pub(super) ready_artifacts: HashSet<String>,
}

impl ArtifactCatalog {
    pub(super) fn preparing(manifest: &FirmwareManifest) -> Result<Self, String> {
        Ok(Self {
            format_version: CATALOG_VERSION,
            revision: manifest_revision(manifest)?,
            preparation: Preparation::Preparing,
            ready_artifacts: HashSet::new(),
        })
    }
}

pub(super) fn manifest_revision(manifest: &FirmwareManifest) -> Result<String, String> {
    let bytes = serde_json::to_vec(manifest).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

#[derive(Clone)]
pub(super) struct Artifact {
    pub(super) id: String,
    pub(super) filename: String,
    gzip: bool,
    source: String,
    transport: String,
    sha256: Option<String>,
    pub(super) required: bool,
    pub(super) context: String,
}

impl Artifact {
    pub(super) fn from_location(
        revision: &str,
        context: String,
        location: &manifest::Location,
    ) -> Result<Self, String> {
        let source = nonempty(location.location.as_deref())
            .ok_or_else(|| format!("{context}.Location is required for an update"))?;
        let transport = nonempty(location.location_type.as_deref())
            .ok_or_else(|| format!("{context}.LocationType is required for an update"))?;
        let filename = source_filename(location)
            .ok_or_else(|| format!("{context} must specify a safe FileName or URL basename"))?;
        // Validate both path components before joining; never trust FileName.
        artifact_cache_path(Path::new(""), "artifact", &filename)
            .map_err(|_| format!("{context}.FileName must be a safe filename"))?;
        // Framed fields prevent concatenation collisions. Manifest revision and
        // full hierarchy path distinguish boards, channels and repeated names.
        // This per-reference identity is the persisted v1 contract. A shared
        // byte cache can deduplicate URLs separately; changing these IDs needs
        // a catalog migration/version policy, not a silent hash substitution.
        let identity = serde_json::to_vec(&(revision, &context, source, transport, &filename))
            .map_err(|error| error.to_string())?;
        let payload = package_filename(&filename);
        let gzip = payload != filename
            || (is_package(payload)
                && filename_from_location(source)
                    .is_ok_and(|name| name.to_ascii_lowercase().ends_with(".gz")));
        Ok(Self {
            id: format!("{:x}", Sha256::digest(identity)),
            filename: payload.to_owned(),
            gzip,
            source: source.to_owned(),
            transport: transport.to_owned(),
            sha256: location.sha256.clone(),
            required: location.required.unwrap_or(true),
            context,
        })
    }

    pub(super) fn cache_path(&self, cache: &Path) -> Result<PathBuf, String> {
        // Separate decoded files from legacy caches that may contain compressed
        // bytes under an explicit, uncompressed FileName.
        let root = if self.gzip {
            cache.join("gzip")
        } else {
            cache.to_owned()
        };
        artifact_cache_path(&root, &self.id, &self.filename).map_err(|error| error.to_string())
    }

    fn download_path(&self, payload: &Path) -> PathBuf {
        if self.gzip {
            payload.with_file_name(format!("{}.gz", self.filename))
        } else {
            payload.to_owned()
        }
    }

    async fn verify_cached_digest(&self, path: &Path, expected: &str) -> Result<(), ArtifactError> {
        let source = self.download_path(path);
        let actual = file_sha256(&source).await?;
        if !expected.eq_ignore_ascii_case(&actual) {
            return Err(ArtifactError::Cache(format!(
                "sha256 mismatch for {}: expected {expected}, got {actual}",
                source.display()
            )));
        }
        if self.gzip {
            gzip::verify_payload(&source, path).await?;
        }
        Ok(())
    }

    fn is_http(&self) -> bool {
        matches!(
            self.transport.trim().to_ascii_lowercase().as_str(),
            "http" | "https" | "artifactory" | "jfrog"
        )
    }

    /// Reuse stored bytes for comparison only with a matching manifest digest.
    /// No basename search or unverified cache fallback is permitted.
    pub(super) async fn verified_comparison_cache(&self, cache: &Path) -> Option<PathBuf> {
        let expected = self
            .sha256
            .as_deref()
            .filter(|value| is_valid_sha256_hex(value))?;
        let path = self.cache_path(cache).ok()?;
        self.verify_cached_digest(&path, expected).await.ok()?;
        Some(path)
    }

    /// Reuse an exact prepared artifact, not a filename-based cache guess.
    /// Supplied hashes are always checked; the deployment's HTTP digest policy
    /// also applies when the stored object predates that policy.
    pub(super) async fn prepared_comparison_cache(
        &self,
        cache: &ComparisonCache,
        require_sha256: bool,
    ) -> Option<PathBuf> {
        if self.sha256.is_some() {
            return self.verified_comparison_cache(&cache.root).await;
        }
        if (require_sha256 && self.is_http()) || !cache.ready_artifacts.contains(&self.id) {
            return None;
        }
        let path = self.cache_path(&cache.root).ok()?;
        tokio::fs::metadata(&path)
            .await
            .ok()
            .filter(|metadata| metadata.is_file())
            .map(|_| path)
    }

    /// When SHA-256 is required, refuse HTTP(S) artifacts with no catalog digest
    /// and re-hash the cached file when a digest is present. Optional NVOS
    /// switch images use this path as well as required firmware payloads.
    pub(super) async fn verify_required_http_digest(
        &self,
        cache: &Path,
    ) -> Result<(), ArtifactError> {
        if !self.is_http() {
            return Ok(());
        }
        let Some(expected) = self.sha256.as_deref() else {
            return Err(ArtifactError::InvalidArgument(format!(
                "firmware artifact {} is missing a required Sha256 digest",
                redact_location_for_logging(&self.source)
            )));
        };
        if !is_valid_sha256_hex(expected) {
            return Err(ArtifactError::InvalidArgument(format!(
                "invalid expected sha256 for {}: expected 64 hex characters",
                self.filename
            )));
        }
        let path = self.cache_path(cache).map_err(ArtifactError::Cache)?;
        self.verify_cached_digest(&path, expected).await
    }
}

fn is_package(name: &str) -> bool {
    name.rsplit_once('.').is_some_and(|(_, ext)| {
        ["fwpkg", "pldm", "bin"]
            .iter()
            .any(|suffix| ext.eq_ignore_ascii_case(suffix))
    })
}

/// Match hardware profiles and recovery rules against the package inside
/// gzip. Other formats, including power shelf tar.gz bundles, pass through.
fn package_filename(name: &str) -> &str {
    match name.rsplit_once('.') {
        Some((inner, ext)) if ext.eq_ignore_ascii_case("gz") && is_package(inner) => inner,
        _ => name,
    }
}

pub(super) fn advertised_filename(location: &manifest::Location) -> Option<String> {
    source_filename(location).map(|name| package_filename(&name).to_owned())
}

fn source_filename(location: &manifest::Location) -> Option<String> {
    nonempty(location.file_name.as_deref())
        .map(str::to_owned)
        .or_else(|| {
            location
                .location
                .as_deref()
                .and_then(|source| filename_from_location(source).ok())
        })
}

/// A null/blank URL is advertised metadata, not a payload candidate. A present
/// URL still requires valid transport and filename metadata in `from_location`.
pub(super) fn has_download_location(location: &manifest::Location) -> bool {
    nonempty(location.location.as_deref()).is_some()
}

/// Deduplicate references before starting I/O and bound the number of in-flight
/// downloads. Publish one ID per successful unique artifact through the optional
/// channel without awaiting storage updates. The channel must have capacity for
/// every unique input ID; reporting errors are logged without failing downloads.
/// Optional failures cannot accidentally become executable targets.
pub(super) async fn materialize(
    artifacts: &[Artifact],
    cache: &Path,
    access_token: Option<&str>,
    require_sha256: bool,
    policy: &ArtifactDownloadPolicy,
    cancel: &CancellationToken,
    progress: Option<tokio::sync::mpsc::Sender<String>>,
) -> Result<HashSet<String>, ArtifactError> {
    let client = build_artifact_http_client(policy.clone())?;
    let unique: BTreeMap<_, _> = artifacts
        .iter()
        .map(|artifact| (artifact.id.clone(), artifact.clone()))
        .collect();
    let mut downloads = futures::stream::iter(unique.into_values().map(|artifact| {
        let client = &client;
        async move {
            let result = async {
                let destination = artifact
                    .cache_path(cache)
                    .map_err(ArtifactError::InvalidArgument)?;
                let source = artifact.download_path(&destination);
                download_artifact(
                    ArtifactDownload {
                        location: &artifact.source,
                        location_type: &artifact.transport,
                        component: &artifact.context,
                        bundle: None,
                        access_token,
                        sha256: ArtifactSha256::from_catalog(
                            artifact.sha256.clone(),
                            require_sha256,
                        ),
                    },
                    &source,
                    client,
                )
                .await?;
                if artifact.gzip {
                    gzip::unpack(&source, &destination, &artifact.filename).await?;
                }
                Ok(())
            };
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(ArtifactError::Cancelled),
                result = result => result,
            };
            (artifact, result)
        }
    }))
    .buffer_unordered(DOWNLOAD_CONCURRENCY);
    let mut ready = HashSet::new();
    let mut failures = Vec::new();
    while let Some((artifact, result)) = downloads.next().await {
        match result {
            Ok(()) => {
                ready.insert(artifact.id.clone());

                if let Some(progress) = &progress
                    && let Err(error) = progress.try_send(artifact.id)
                {
                    tracing::warn!(context = artifact.context, %error, "cannot report artifact preparation progress");
                }
            }
            Err(error) if artifact.required => {
                tracing::error!(context = artifact.context, %error, "required artifact unavailable");
                failures.push(error.context(artifact.context));
            }
            Err(error) => {
                tracing::warn!(context = artifact.context, %error, "optional artifact unavailable")
            }
        }
    }
    if cancel.is_cancelled() {
        return Err(ArtifactError::Cancelled);
    }
    if failures.is_empty() {
        Ok(ready)
    } else {
        Err(ArtifactError::Multiple(failures))
    }
}

#[cfg(test)]
mod tests;
