use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use chrono::Utc;
use hmac::{Hmac, Mac};
use http::{Method, Request};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutMode, PutPayload};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use std::sync::Arc;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum StorageConfig {
    S3 {
        endpoint: String,
        bucket: String,
        region: String,
        access_key: String,
        secret_key: String,
    },
    LocalFs(PathBuf),
}

impl StorageConfig {
    pub fn from_env_or_local(local_fallback: PathBuf) -> Self {
        if let Ok(endpoint) = std::env::var("S3_ENDPOINT") {
            if !endpoint.trim().is_empty() {
                return StorageConfig::S3 {
                    endpoint,
                    bucket: std::env::var("S3_BUCKET").unwrap_or_else(|_| "poc-wal".into()),
                    region: std::env::var("S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
                    access_key: std::env::var("S3_ACCESS_KEY")
                        .unwrap_or_else(|_| "minioadmin".into()),
                    secret_key: std::env::var("S3_SECRET_KEY")
                        .unwrap_or_else(|_| "minioadmin".into()),
                };
            }
        }
        StorageConfig::LocalFs(local_fallback)
    }

    pub fn backend_label(&self) -> String {
        match self {
            StorageConfig::S3 {
                endpoint, bucket, ..
            } => format!("S3 ({endpoint}, bucket={bucket}, conditional_put=ETagMatch)"),
            StorageConfig::LocalFs(p) => {
                format!(
                    "object_store::local::LocalFileSystem ({}, PutMode::Create)",
                    p.display()
                )
            }
        }
    }
}

pub async fn build_object_store(config: &StorageConfig) -> Result<(Arc<dyn ObjectStore>, String)> {
    match config {
        StorageConfig::S3 {
            endpoint,
            bucket,
            region,
            access_key,
            secret_key,
        } => {
            ensure_s3_bucket_exists(endpoint, bucket, region, access_key, secret_key).await?;
            let store = AmazonS3Builder::new()
                .with_endpoint(endpoint)
                .with_region(region)
                .with_bucket_name(bucket)
                .with_access_key_id(access_key)
                .with_secret_access_key(secret_key)
                .with_allow_http(true)
                .with_conditional_put(S3ConditionalPut::ETagMatch)
                .build()
                .context("failed to build AmazonS3 object_store client")?;
            let arc: Arc<dyn ObjectStore> = Arc::new(store);
            verify_put_create_support(&arc).await?;
            Ok((arc, config.backend_label()))
        }
        StorageConfig::LocalFs(dir) => {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("failed to create local object store dir {dir:?}"))?;
            let store = LocalFileSystem::new_with_prefix(dir)
                .context("failed to create LocalFileSystem")?;
            let arc: Arc<dyn ObjectStore> = Arc::new(store);
            verify_put_create_support(&arc).await?;
            Ok((arc, config.backend_label()))
        }
    }
}

pub async fn ensure_s3_bucket_exists(
    endpoint: &str,
    bucket: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<()> {
    let endpoint_trimmed = endpoint.trim_end_matches('/');
    let uri_str = format!("{endpoint_trimmed}/{bucket}");
    let uri: http::Uri = uri_str
        .parse()
        .with_context(|| format!("invalid S3 URI {uri_str}"))?;
    let host = uri
        .authority()
        .map(|a| a.as_str().to_string())
        .ok_or_else(|| anyhow!("missing host authority in S3 endpoint {endpoint}"))?;

    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let payload_hash = hex::encode(Sha256::digest(b""));
    let canonical_uri = format!("/{bucket}");
    let canonical_headers = format!(
        "host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"
    );
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!(
        "PUT\n{canonical_uri}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let credential_scope = format!("{date_stamp}/{region}/s3/aws4_request");
    let canonical_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_hash}");

    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, b"s3");
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let auth_header = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method(Method::PUT)
        .uri(uri)
        .header("host", &host)
        .header("x-amz-content-sha256", &payload_hash)
        .header("x-amz-date", &amz_date)
        .header("authorization", auth_header)
        .body(Full::new(Bytes::new()))?;

    let resp = client
        .request(req)
        .await
        .with_context(|| format!("failed to contact S3 endpoint {endpoint}"))?;
    let status = resp.status();
    if status.is_success() || status.as_u16() == 409 {
        return Ok(());
    }
    let body = resp.into_body().collect().await?.to_bytes();
    Err(anyhow!(
        "S3 create bucket '{bucket}' returned HTTP {}: {}",
        status,
        String::from_utf8_lossy(&body)
    ))
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key size");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

pub async fn verify_put_create_support(store: &Arc<dyn ObjectStore>) -> Result<()> {
    let nonce: u64 = rand::random();
    let probe = ObjPath::from(format!(
        "_probe/put-create-{}-{}-{}.tmp",
        std::process::id(),
        Utc::now().timestamp_nanos_opt().unwrap_or(0),
        nonce
    ));
    let payload = PutPayload::from_static(b"put-mode-create-probe");

    store
        .put_opts(&probe, payload.clone(), PutMode::Create.into())
        .await
        .context("first PutMode::Create probe failed")?;

    let second = store
        .put_opts(&probe, payload, PutMode::Create.into())
        .await;
    let _ = store.delete(&probe).await;

    match second {
        Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
        Ok(_) => Err(anyhow!(
            "object_store backend does NOT enforce PutMode::Create (second PUT succeeded!)"
        )),
        Err(e) => Err(anyhow!(
            "unexpected error on duplicate PutMode::Create probe: {e}"
        )),
    }
}
