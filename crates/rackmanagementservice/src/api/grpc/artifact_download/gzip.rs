// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Stream gzip packages to a temporary file or a digest for cache verification.

use std::io::{ErrorKind, Read, Write};
use std::path::Path;

use flate2::read::MultiGzDecoder;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{ArtifactError, file_sha256, firmware_temp_file};

// Bound expansion independently of the untrusted gzip trailer and Content-Length.
const MAX_PACKAGE_BYTES: u64 = 4 * 1024 * 1024 * 1024;

fn decode(
    input: impl Read,
    mut output: impl Write,
    limit: u64,
    cancel: &CancellationToken,
) -> Result<(), ArtifactError> {
    let mut decoder = MultiGzDecoder::new(input);
    let mut buffer = vec![0; 64 * 1024];
    let mut size = 0u64;
    loop {
        if cancel.is_cancelled() {
            return Err(ArtifactError::Cancelled);
        }
        let read = match decoder.read(&mut buffer) {
            Ok(0) if size > 0 => break,
            Ok(n) => n,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::InvalidInput | ErrorKind::InvalidData | ErrorKind::UnexpectedEof
                ) =>
            {
                return Err(ArtifactError::Integrity(format!(
                    "failed to decompress gzip firmware package: {error}"
                )));
            }
            Err(error) => return Err(error.into()),
        };
        size += read as u64;
        if size == 0 || size > limit {
            return Err(ArtifactError::Integrity(format!(
                "decompressed firmware package must contain 1 to {limit} bytes"
            )));
        }
        output.write_all(&buffer[..read])?;
    }
    output.flush()?;
    Ok(())
}

async fn decode_archive<W: Write + Send + 'static>(
    archive: &Path,
    mut output: W,
) -> Result<W, ArtifactError> {
    let input = tokio::fs::File::open(archive).await?.into_std().await;
    // Dropping a JoinHandle cannot stop a running blocking task.
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    tokio::task::spawn_blocking(move || {
        decode(input, &mut output, MAX_PACKAGE_BYTES, &cancel)?;
        Ok(output)
    })
    .await
    .map_err(|error| ArtifactError::Cache(format!("gzip worker failed: {error}")))?
}

/// Publish the decoded package only after validating the entire gzip stream.
pub(in crate::api::grpc) async fn unpack(
    archive: &Path,
    destination: &Path,
    filename: &str,
) -> Result<(), ArtifactError> {
    // Only the async caller can publish the package. Dropping the future on
    // cancellation removes the temp path even if the worker is still writing.
    let temp = firmware_temp_file(destination, filename).await?;
    let output = tokio::fs::File::try_clone(&temp).await?.into_std().await;
    if let Err(error) = decode_archive(archive, output).await {
        // A corrupt archive must not pass a future size-only cache check.
        if matches!(error, ArtifactError::Integrity(_)) {
            super::remove_invalid_cached_file(archive).await?;
        }
        return Err(error);
    }
    if let Err(error) = temp.persist(destination).await {
        if let Err(cleanup) = tokio::fs::remove_file(&error.path).await {
            tracing::warn!(%cleanup, "failed to remove gzip firmware temp file");
        }
        return Err(ArtifactError::Cache(format!(
            "failed to publish {}: {}",
            destination.display(),
            error.error
        )));
    }
    Ok(())
}

/// The manifest authenticates the archive. Also check the bytes that will
/// actually be passed to the device or package parser.
pub(in crate::api::grpc) async fn verify_payload(
    archive: &Path,
    payload: &Path,
) -> Result<(), ArtifactError> {
    let decoded = decode_archive(archive, Sha256::new()).await?;
    if file_sha256(payload).await? != hex::encode(decoded.finalize()) {
        return Err(ArtifactError::Integrity(format!(
            "decompressed firmware package does not match archive: {}",
            payload.display()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_stops_decompression_between_chunks() {
        struct CancelOnWrite(CancellationToken);

        impl Write for CancelOnWrite {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                assert!(!self.0.is_cancelled(), "wrote after cancellation");
                self.0.cancel();
                Ok(buf.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&vec![0; 128 * 1024]).unwrap();
        let archive = encoder.finish().unwrap();
        let cancel = CancellationToken::new();
        let result = decode(
            archive.as_slice(),
            CancelOnWrite(cancel.clone()),
            MAX_PACKAGE_BYTES,
            &cancel,
        );
        assert!(matches!(result, Err(ArtifactError::Cancelled)));
    }

    #[test]
    fn expansion_limit_includes_all_gzip_members() {
        let mut archive = Vec::new();
        for _ in 0..2 {
            let mut encoder =
                flate2::write::GzEncoder::new(&mut archive, flate2::Compression::fast());
            encoder.write_all(b"abc").unwrap();
            encoder.finish().unwrap();
        }
        let mut output = Vec::new();
        let cancel = CancellationToken::new();
        decode(archive.as_slice(), &mut output, 6, &cancel).unwrap();
        assert_eq!(output, b"abcabc");
        output.clear();
        assert!(decode(archive.as_slice(), &mut output, 5, &cancel).is_err());
        assert!(output.len() <= 5);
    }
}
