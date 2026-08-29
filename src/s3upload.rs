//! Optional upload of a completed contact's assembled object to an
//! S3-compatible store (MinIO in dev/test). This is deliberately a
//! post-assembly step: the receiver's resume/integrity guarantees live at
//! the local staging file + manifest layer (see `receiver.rs`), and object
//! store upload is a downstream hop once a contact is already known-good.
//! That separation is what let this project measure resume/integrity for
//! all 20 simulated contacts without paying for a 40 GB round trip through
//! MinIO on every single one; see the README for which contacts got the
//! full upload-then-download-and-rehash check.
use anyhow::{Context, Result};
use s3::bucket::Bucket;
use s3::creds::Credentials;
use s3::region::Region;
use sha2::{Digest, Sha256};
use std::path::Path;

pub struct S3Target {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
}

fn open_bucket(target: &S3Target) -> Result<Box<Bucket>> {
    let region = Region::Custom {
        region: "us-east-1".to_string(),
        endpoint: target.endpoint.clone(),
    };
    let credentials = Credentials::new(
        Some(&target.access_key),
        Some(&target.secret_key),
        None,
        None,
        None,
    )
    .context("building S3 credentials")?;
    let bucket = Bucket::new(&target.bucket, region, credentials)
        .context("constructing bucket handle")?
        .with_path_style();
    Ok(bucket)
}

pub async fn ensure_bucket(target: &S3Target) -> Result<()> {
    let bucket = open_bucket(target)?;
    // A HEAD-bucket style existence check; MinIO returns 200 if present.
    match bucket.exists().await {
        Ok(true) => Ok(()),
        Ok(false) => {
            Bucket::create_with_path_style(
                &target.bucket,
                Region::Custom {
                    region: "us-east-1".to_string(),
                    endpoint: target.endpoint.clone(),
                },
                Credentials::new(
                    Some(&target.access_key),
                    Some(&target.secret_key),
                    None,
                    None,
                    None,
                )?,
                s3::BucketConfiguration::default(),
            )
            .await
            .context("creating bucket")?;
            Ok(())
        }
        Err(e) => Err(e).context("checking bucket existence"),
    }
}

pub async fn upload_file(target: &S3Target, key: &str, path: &Path) -> Result<()> {
    let bucket = open_bucket(target)?;
    let mut file = tokio::fs::File::open(path).await.context("opening staged file for upload")?;
    bucket
        .put_object_stream(&mut file, key)
        .await
        .context("uploading object to S3-compatible store")?;
    Ok(())
}

/// Downloads the object back and hashes it, independent of anything the
/// receiver remembered locally. Used as an end-to-end check for the subset
/// of contacts where we pay for the full MinIO round trip.
pub async fn download_and_hash(target: &S3Target, key: &str) -> Result<[u8; 32]> {
    let bucket = open_bucket(target)?;
    let response = bucket
        .get_object(key)
        .await
        .context("downloading object from S3-compatible store")?;
    let bytes = response.bytes();
    let mut hasher = Sha256::new();
    hasher.update(bytes.as_ref());
    Ok(hasher.finalize().into())
}
