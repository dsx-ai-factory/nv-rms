// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::*;
use std::time::Duration;

#[tokio::test]
async fn slow_progress_consumer_does_not_block_downloads() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("firmware.bin");

    tokio::fs::write(&source, b"firmware fixture")
        .await
        .unwrap();

    let location = serde_json::from_value(serde_json::json!({
        "Location": source, "LocationType": "file"
    }))
    .unwrap();

    // Include a queued artifact beyond the initial concurrency limit.
    let count = DOWNLOAD_CONCURRENCY + 1;

    let mut artifacts: Vec<_> = (0..count)
        .map(|index| {
            Artifact::from_location("revision", format!("artifact-{index}"), &location).unwrap()
        })
        .collect();

    artifacts.push(artifacts.first().unwrap().clone());

    let cache = temp.path().join("cache");
    let policy = ArtifactDownloadPolicy::default();
    let cancel = CancellationToken::new();
    let (updates, mut changes) = tokio::sync::mpsc::channel(count);

    // Leave the receiver unread until every download has completed.
    let ready = tokio::time::timeout(
        Duration::from_secs(5),
        materialize(
            &artifacts,
            &cache,
            None,
            false,
            &policy,
            &cancel,
            Some(updates),
        ),
    )
    .await
    .expect("downloads must complete with an unread progress receiver")
    .unwrap();

    let mut reported = HashSet::new();

    while let Ok(artifact_id) = changes.try_recv() {
        assert!(
            reported.insert(artifact_id),
            "each artifact is reported once"
        );
    }

    assert_eq!(reported, ready);
    assert_eq!(ready.len(), count);

    for artifact in artifacts {
        assert!(artifact.cache_path(&cache).unwrap().is_file());
    }
}

#[tokio::test]
async fn cached_artifact_missing_digest_error_redacts_the_source() {
    let location = serde_json::from_value(serde_json::json!({
        "Location": "https://USER:PASSWORD@example.test/fw.bin?token=SECRET#FRAGMENT",
        "LocationType": "https"
    }))
    .unwrap();

    let artifact = Artifact::from_location("revision", "BMC".to_owned(), &location).unwrap();
    let cache = tempfile::tempdir().unwrap();

    let error = artifact
        .verify_required_http_digest(cache.path())
        .await
        .unwrap_err();

    assert_eq!(
        error.to_string(),
        "firmware artifact https://example.test/fw.bin is missing a required Sha256 digest"
    );

    assert_eq!(
        error.job_error(),
        crate::orchestrator::job_lifecycle::JobError::InvalidArgument
    );
}

#[tokio::test]
async fn optional_failures_do_not_enter_ready_or_fail_required_preparation() {
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::path("/good.bin"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(b"firmware"))
        .mount(&server)
        .await;
    let artifact = |name: &str, required| {
        Artifact::from_location("revision", name.to_owned(),
        &serde_json::from_value(serde_json::json!({
            "Location": format!("{}/{name}", server.uri()), "LocationType": "http", "Required": required
        })).unwrap()).unwrap()
    };
    let good = artifact("good.bin", true);
    let optional = artifact("optional-missing.bin", false);
    let required = artifact("required-missing.bin", true);
    let temp = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let (updates, mut changes) = tokio::sync::mpsc::channel(2);

    let ready = materialize(
        &[good.clone(), optional.clone()],
        temp.path(),
        None,
        false,
        &ArtifactDownloadPolicy::default(),
        &cancel,
        Some(updates),
    )
    .await
    .unwrap();

    assert_eq!(ready, HashSet::from([good.id.clone()]));
    assert_eq!(changes.try_recv().unwrap(), good.id);
    assert!(changes.try_recv().is_err());
    assert!(!optional.cache_path(temp.path()).unwrap().exists());

    let (updates, mut changes) = tokio::sync::mpsc::channel(3);

    let error = materialize(
        &[good.clone(), optional, required],
        temp.path(),
        None,
        false,
        &ArtifactDownloadPolicy::default(),
        &cancel,
        Some(updates),
    )
    .await
    .unwrap_err();

    assert_eq!(changes.try_recv().unwrap(), good.id);
    assert!(changes.try_recv().is_err());

    let ArtifactError::Multiple(errors) = error else {
        panic!("required failure must be retained");
    };
    assert_eq!(errors.len(), 1);
    assert!(errors[0].to_string().contains("required-missing.bin"));
    assert_eq!(
        errors[0].job_error(),
        crate::orchestrator::job_lifecycle::JobError::FileNotFound
    );
    assert!(good.cache_path(temp.path()).unwrap().is_file());
}

#[tokio::test]
async fn cancelling_during_a_retry_backoff_stops_the_download() {
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::method("GET"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    let location = serde_json::from_value(serde_json::json!({
        "Location": format!("{}/bmc.fwpkg", server.uri()), "LocationType": "http"
    }))
    .unwrap();
    let artifact = Artifact::from_location("revision", "BMC".to_owned(), &location).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let cancel = CancellationToken::new();
    let policy = ArtifactDownloadPolicy::default();
    let cancel_during_backoff = async {
        while server.received_requests().await.unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // Let the 503 reach the client, so the cancel lands in the 2 s wait.
        tokio::time::sleep(Duration::from_millis(200)).await;
        cancel.cancel();
        std::time::Instant::now()
    };
    let (result, cancelled_at) = tokio::join!(
        materialize(
            std::slice::from_ref(&artifact),
            temp.path(),
            None,
            false,
            &policy,
            &cancel,
            None,
        ),
        cancel_during_backoff
    );
    assert!(matches!(result, Err(ArtifactError::Cancelled)));
    // Returning well inside the backoff shows the cancel ended the wait.
    assert!(cancelled_at.elapsed() < Duration::from_secs(1));
    server.verify().await;
}

#[tokio::test]
async fn cancelling_a_large_local_copy_removes_the_partial_file() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("large.fwpkg");
    let file = tokio::fs::File::create(&source).await.unwrap();
    // Sparse source avoids allocating a large fixture in memory or on disk.
    file.set_len(128 * 1024 * 1024).await.unwrap();
    drop(file);
    let location = serde_json::from_value(serde_json::json!({
        "Location": source, "LocationType": "file"
    }))
    .unwrap();
    let artifact = Artifact::from_location("revision", "BMC".to_owned(), &location).unwrap();
    let cache = temp.path().join("cache");
    let destination = artifact.cache_path(&cache).unwrap();
    let directory = destination.parent().unwrap();
    let cancel = CancellationToken::new();
    let policy = ArtifactDownloadPolicy::default();
    let watch_copy = async {
        loop {
            match tokio::fs::read_dir(directory).await {
                Ok(mut entries) => {
                    while let Some(entry) = entries.next_entry().await.unwrap() {
                        if entry.file_name().to_string_lossy().ends_with(".tmp")
                            && entry.metadata().await.unwrap().len() > 0
                        {
                            cancel.cancel();
                            return;
                        }
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => panic!("reading artifact cache: {error}"),
            }
            tokio::task::yield_now().await;
        }
    };
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        let (result, ()) = tokio::join!(
            materialize(
                std::slice::from_ref(&artifact),
                &cache,
                None,
                false,
                &policy,
                &cancel,
                None,
            ),
            watch_copy
        );
        result
    })
    .await
    .expect("observe and cancel the in-progress copy");
    assert!(matches!(result, Err(ArtifactError::Cancelled)));
    assert!(!destination.exists());
    assert!(
        tokio::fs::read_dir(directory)
            .await
            .unwrap()
            .next_entry()
            .await
            .unwrap()
            .is_none()
    );
    // Pending filesystem work must not recreate the cancelled temporary path.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        tokio::fs::read_dir(directory)
            .await
            .unwrap()
            .next_entry()
            .await
            .unwrap()
            .is_none()
    );
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(bytes).unwrap();
    encoder.finish().unwrap()
}

#[tokio::test]
async fn gzip_http_verifies_the_archive_and_delivers_the_package() {
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    let package = b"firmware payload";
    let archive = gzip(package);
    let digest = hex::encode(Sha256::digest(&archive));
    Mock::given(wiremock::matchers::path("/download"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(archive))
        .expect(1)
        .mount(&server)
        .await;
    let location = serde_json::from_value(serde_json::json!({
        "Location": format!("{}/download", server.uri()),
        "LocationType": "jfrog", "FileName": "bmc.fwpkg.gz", "Sha256": digest
    }))
    .unwrap();
    let artifact = Artifact::from_location("revision", "BMC".to_owned(), &location).unwrap();
    let cache = tempfile::tempdir().unwrap();
    for _ in 0..2 {
        let ready = materialize(
            std::slice::from_ref(&artifact),
            cache.path(),
            None,
            true,
            &ArtifactDownloadPolicy::default(),
            &CancellationToken::new(),
            None,
        )
        .await
        .unwrap();
        assert!(ready.contains(&artifact.id));
    }
    let path = artifact.cache_path(cache.path()).unwrap();
    assert_eq!(path.file_name().unwrap(), "bmc.fwpkg");
    assert_eq!(std::fs::read(&path).unwrap(), package);
    artifact
        .verify_required_http_digest(cache.path())
        .await
        .unwrap();
    assert_eq!(
        artifact
            .verified_comparison_cache(cache.path())
            .await
            .as_ref(),
        Some(&path)
    );
    std::fs::write(&path, b"tampered").unwrap();
    assert!(
        artifact
            .verify_required_http_digest(cache.path())
            .await
            .is_err()
    );
    assert!(
        artifact
            .verified_comparison_cache(cache.path())
            .await
            .is_none()
    );
    std::fs::write(&path, package).unwrap();
    std::fs::write(artifact.download_path(&path), gzip(b"other")).unwrap();
    let error = artifact
        .verify_required_http_digest(cache.path())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("sha256 mismatch"));
}

#[test]
fn gzip_package_names_respect_profiles_and_preserve_native_archives() {
    for (url, filename, expected, compressed) in [
        ("board.fwpkg.gz?sig=abc", None, "board.fwpkg", true),
        ("board.gz", Some("bios.bin"), "bios.bin", true),
        (
            "download",
            Some("nic.signed.pldm.GZ"),
            "nic.signed.pldm",
            true,
        ),
        ("board.fwpkg?name=x.gz", None, "board.fwpkg", false),
        ("shelf.tar.gz", None, "shelf.tar.gz", false),
    ] {
        let location = serde_json::from_value(serde_json::json!({
            "Location": format!("https://example.test/{url}"),
            "LocationType": "https", "FileName": filename
        }))
        .unwrap();
        assert_eq!(advertised_filename(&location).unwrap(), expected);
        let artifact = Artifact::from_location("revision", "test".to_owned(), &location).unwrap();
        assert_eq!(artifact.filename, expected);
        assert_eq!(artifact.gzip, compressed);
    }
}

#[tokio::test]
async fn gzip_rejects_a_digest_of_the_inner_package_before_staging() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("bios.bin.gz");
    let cache = temp.path().join("cache");
    let package = b"firmware";
    std::fs::write(&source, gzip(package)).unwrap();
    let location = serde_json::from_value(serde_json::json!({
        "Location": source, "LocationType": "file",
        "Sha256": hex::encode(Sha256::digest(package))
    }))
    .unwrap();
    let artifact = Artifact::from_location("revision", "BIOS".to_owned(), &location).unwrap();
    let error = materialize(
        std::slice::from_ref(&artifact),
        &cache,
        None,
        false,
        &ArtifactDownloadPolicy::default(),
        &CancellationToken::new(),
        None,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("sha256 mismatch"));
    let path = artifact.cache_path(&cache).unwrap();
    assert!(!path.exists());
    assert!(!artifact.download_path(&path).exists());
}

#[tokio::test]
async fn invalid_gzip_never_publishes_a_package_or_reports_ready() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("bmc.fwpkg.gz");
    let cache = temp.path().join("cache");
    let location = serde_json::from_value(serde_json::json!({
        "Location": source, "LocationType": "file"
    }))
    .unwrap();
    let artifact = Artifact::from_location("revision", "BMC".to_owned(), &location).unwrap();
    let path = artifact.cache_path(&cache).unwrap();
    let mut truncated = gzip(b"firmware");
    truncated.pop();
    let mut bad_crc = gzip(b"firmware");
    let crc_offset = bad_crc.len() - 8;
    bad_crc[crc_offset] ^= 1;
    for bytes in [b"invalid".to_vec(), gzip(b""), truncated, bad_crc] {
        std::fs::write(&source, bytes).unwrap();
        let (updates, mut changes) = tokio::sync::mpsc::channel(1);
        let error = materialize(
            std::slice::from_ref(&artifact),
            &cache,
            None,
            false,
            &ArtifactDownloadPolicy::default(),
            &CancellationToken::new(),
            Some(updates),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("decompress"), "{error}");
        assert!(changes.try_recv().is_err());
        assert!(!path.exists());
        assert!(!artifact.download_path(&path).exists());
    }
}
