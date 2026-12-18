//! S3 access layer (Cloudflare R2 compatible: fixed-size multipart parts).

use crate::cloud_args::CloudArgs;
use crate::exit::{CliError, ExitCode};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use aws_sdk_s3::Client;
use bytes::{Bytes, BytesMut};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::io::AsyncRead;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

/// S3 multipart limits (`cloud_providers/aws_s3.py`).
pub const MIN_CHUNK_SIZE: usize = 5 << 20;
pub const MAX_CHUNKS_PER_FILE: usize = 10000;
pub const MAX_ARCHIVE_SIZE: u64 = 1 << 40;
pub const MAX_DELETE_BATCH_SIZE: usize = 1000;

#[derive(Debug, thiserror::Error)]
pub enum CloudError {
    #[error("network error: {0}")]
    Network(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("{0}")]
    NoSuchBucket(String),
    #[error("object already exists: {0}")]
    Exists(String),
    #[error("{0}")]
    Other(String),
}

impl CloudError {
    pub fn exit_code(&self) -> ExitCode {
        match self {
            CloudError::Network(_) => ExitCode::Network,
            _ => ExitCode::Operation,
        }
    }
}

pub type Result<T> = std::result::Result<T, CloudError>;

fn classify<E, R>(what: &str, e: SdkError<E, R>) -> CloudError
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
    R: std::fmt::Debug,
{
    let detail = |e: &SdkError<E, R>| {
        let mut s = format!("{what}: {e}");
        let mut src = std::error::Error::source(e);
        while let Some(x) = src {
            s.push_str(&format!(": {x}"));
            src = x.source();
        }
        s
    };
    match &e {
        SdkError::DispatchFailure(_) | SdkError::TimeoutError(_) => CloudError::Network(detail(&e)),
        SdkError::ServiceError(se) => {
            let code = se.err().code().unwrap_or("");
            // boto3 style: "An error occurred (Code) when calling the X operation: message"
            let detail =
                format!("An error occurred ({code}) when calling {what}: {}", se.err().message().unwrap_or(""));
            match code {
                "NoSuchBucket" => CloudError::NoSuchBucket(detail),
                "NoSuchKey" | "NoSuchUpload" | "NotFound" => CloudError::NotFound(detail),
                _ => CloudError::Other(detail),
            }
        }
        _ => CloudError::Other(detail(&e)),
    }
}

fn error_code<E: ProvideErrorMetadata, R>(e: &SdkError<E, R>) -> Option<String> {
    match e {
        SdkError::ServiceError(se) => se.err().code().map(str::to_string),
        _ => None,
    }
}

/// A key a delete request could not remove.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteFailure {
    pub key: String,
    /// Error code; empty for a non-service error (timeout, connection) of
    /// the one-object fallback, whose `message` then holds the error chain.
    pub code: String,
    pub message: String,
    /// `false` when it comes from the one-object-at-a-time fallback.
    pub bulk: bool,
}

/// `e.response["Error"]["Code"] == "MissingContentMD5" or "content-md5" in message.lower()`
fn missing_content_md5<E: ProvideErrorMetadata, R>(e: &SdkError<E, R>) -> bool {
    match e {
        SdkError::ServiceError(se) => {
            se.err().code() == Some("MissingContentMD5")
                || se.err().message().unwrap_or("").to_lowercase().contains("content-md5")
        }
        _ => false,
    }
}

/// Adds `Content-MD5` (base64 MD5 of the body) before signing, for stores
/// that require it on `DeleteObjects` (the SDK only sends a CRC32 checksum).
#[derive(Debug)]
struct ContentMd5;

impl aws_smithy_runtime_api::client::interceptors::Intercept for ContentMd5 {
    fn name(&self) -> &'static str {
        "ContentMd5"
    }

    fn modify_before_signing(
        &self,
        context: &mut aws_smithy_runtime_api::client::interceptors::context::BeforeTransmitInterceptorContextMut<'_>,
        _rc: &aws_smithy_runtime_api::client::runtime_components::RuntimeComponents,
        _cfg: &mut aws_smithy_types::config_bag::ConfigBag,
    ) -> std::result::Result<(), aws_smithy_runtime_api::box_error::BoxError> {
        use md5::Digest;
        let req = context.request_mut();
        let body = req.body().bytes().ok_or("DeleteObjects body is not in memory")?;
        let digest = aws_smithy_types::base64::encode(md5::Md5::digest(body));
        req.headers_mut().insert("content-md5", digest);
        Ok(())
    }
}

/// `s3://bucket/prefix` destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Target {
    pub bucket: String,
    pub prefix: String,
}

impl S3Target {
    pub fn parse(url: &str) -> std::result::Result<Self, CliError> {
        let rest = url.strip_prefix("s3://").ok_or_else(|| CliError::new(format!("Invalid s3 URL address: {url}")))?;
        let (bucket, path) = rest.split_once('/').unwrap_or((rest, ""));
        if bucket.is_empty() {
            return Err(CliError::new(format!("Invalid s3 URL address: {url}")));
        }
        Ok(S3Target { bucket: bucket.to_string(), prefix: path.trim_matches('/').to_string() })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub key: String,
    pub size: u64,
}

#[derive(Debug, Clone)]
pub struct UploadStats {
    pub start_time: SystemTime,
    pub end_time: SystemTime,
    /// part number -> (start, end)
    pub parts: BTreeMap<u32, (SystemTime, SystemTime)>,
    pub size: u64,
    /// Part sizes as reported by ListParts right before completion.
    pub verified_part_sizes: Vec<u64>,
}

fn urlencode(s: &str) -> String {
    let mut o = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => o.push(b as char),
            b' ' => o.push('+'),
            _ => o.push_str(&format!("%{b:02X}")),
        }
    }
    o
}

fn tagging(tags: &[(String, String)]) -> Option<String> {
    if tags.is_empty() {
        None
    } else {
        Some(tags.iter().map(|(k, v)| format!("{}={}", urlencode(k), urlencode(v))).collect::<Vec<_>>().join("&"))
    }
}

/// Environment variable overriding the number of attempts per S3 request.
pub const ENV_MAX_ATTEMPTS: &str = "BARMAN_RS_S3_MAX_ATTEMPTS";
/// Attempts per S3 request (first try included) unless [`ENV_MAX_ATTEMPTS`] is set.
/// A 900 GiB backup is ~45k parts: one part that runs out of attempts fails it.
pub const DEFAULT_MAX_ATTEMPTS: u32 = 10;
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// boto3's default read timeout, used when `--read-timeout` is not given.
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(60);
/// Slowest sustained upload rate (bytes/s) an attempt with a request body is
/// allowed before it is timed out and retried.
pub const MIN_UPLOAD_RATE: u64 = 256 << 10;
/// Least time CompleteMultipartUpload may take before its response headers.
/// The store assembles the parts before answering: S3 sends `200` early and
/// keeps the connection alive with whitespace, R2 may send nothing until it
/// is done. boto3 has no attempt timeout and its read timeout is per recv,
/// so the original never gives up on a slow completion.
pub const COMPLETE_MIN_READ: Duration = Duration::from_secs(15 * 60);
/// Additional completion allowance per part (10000 parts: +500 s).
pub const COMPLETE_PER_PART: Duration = Duration::from_millis(50);

/// `BARMAN_RS_S3_MAX_ATTEMPTS`: an integer in 1..=100 (default 10).
pub fn max_attempts_from_env() -> std::result::Result<u32, CliError> {
    parse_max_attempts(std::env::var(ENV_MAX_ATTEMPTS).ok().as_deref())
}

fn parse_max_attempts(v: Option<&str>) -> std::result::Result<u32, CliError> {
    match v {
        None => Ok(DEFAULT_MAX_ATTEMPTS),
        Some(v) => match v.trim().parse::<u32>() {
            Ok(n) if (1..=100).contains(&n) => Ok(n),
            _ => {
                Err(CliError::new(format!("Invalid value for {ENV_MAX_ATTEMPTS}: {v:?} (expected an integer 1..100)")))
            }
        },
    }
}

/// Standard retry mode: exponential backoff with jitter (1 s initial, 20 s
/// max); 5xx, throttling, timeouts and connection errors are retried. Request
/// bodies are in-memory `Bytes`, so a retried part re-sends the same bytes.
fn retry_config(max_attempts: u32) -> aws_config::retry::RetryConfig {
    aws_config::retry::RetryConfig::standard()
        .with_max_attempts(max_attempts)
        .with_initial_backoff(Duration::from_secs(1))
        .with_max_backoff(Duration::from_secs(20))
}

/// Request timeouts. The SDK's "read timeout" runs from sending the request
/// until the response headers arrive, so it includes uploading the body
/// (unlike boto3's per-recv socket timeout): requests with a body get
/// `read + len / MIN_UPLOAD_RATE` instead. Stalled bodies (no bytes moving
/// for 5 s) are cut short by the SDK's stalled-stream protection, and the
/// download of a GetObject body is not covered by these timeouts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    pub read: Duration,
}

impl Timeouts {
    pub fn new(read_timeout: Option<u64>) -> Timeouts {
        Timeouts { read: read_timeout.map_or(DEFAULT_READ_TIMEOUT, Duration::from_secs) }
    }

    fn config(connect: Duration, read: Duration) -> aws_config::timeout::TimeoutConfig {
        aws_config::timeout::TimeoutConfig::builder()
            .connect_timeout(connect)
            .read_timeout(read)
            // DNS + connect + TLS + read, with some slack.
            .operation_attempt_timeout(connect + read + Duration::from_secs(10))
            .build()
    }

    /// Requests without a (large) body.
    pub fn base(&self) -> aws_config::timeout::TimeoutConfig {
        Self::config(CONNECT_TIMEOUT, self.read)
    }

    /// Requests sending a `len` bytes body (PutObject, UploadPart). The
    /// allowance is rounded up to 30 s steps: the SDK keeps one connection
    /// pool per distinct timeout, so few distinct values keep connections reused.
    pub fn upload(&self, len: usize) -> aws_config::timeout::TimeoutConfig {
        let extra = (len as u64).div_ceil(MIN_UPLOAD_RATE).div_ceil(30) * 30;
        Self::config(CONNECT_TIMEOUT, self.read + Duration::from_secs(extra))
    }

    fn upload_override(&self, len: usize) -> aws_sdk_s3::config::Builder {
        aws_sdk_s3::config::Builder::new().timeout_config(self.upload(len))
    }

    /// CompleteMultipartUpload of `parts` parts: read = max(read, 15 min) +
    /// 50 ms per part, rounded up to whole minutes (10000 parts: 24 min);
    /// attempt = connect + read + 10 s as for every request.
    pub fn complete(&self, parts: usize) -> aws_config::timeout::TimeoutConfig {
        Self::config(CONNECT_TIMEOUT, Self::complete_read(self.read, parts))
    }

    fn complete_read(read: Duration, parts: usize) -> Duration {
        let read = read.max(COMPLETE_MIN_READ) + COMPLETE_PER_PART * parts as u32;
        Duration::from_secs((read.as_millis() as u64).div_ceil(60_000) * 60)
    }
}

/// S3/R2 ETag of a completed multipart upload: hex MD5 of the concatenated
/// binary MD5s of the parts, `-`, number of parts. `None` when a part ETag
/// is not a plain MD5 (e.g. SSE-KMS on S3), so it cannot be predicted.
pub fn multipart_etag<'a>(part_etags: impl IntoIterator<Item = &'a str>) -> Option<String> {
    use md5::Digest;
    let mut h = md5::Md5::new();
    let mut n = 0usize;
    for e in part_etags {
        let e = e.trim_matches('"');
        if e.len() != 32 {
            return None;
        }
        let mut raw = [0u8; 16];
        for (i, b) in raw.iter_mut().enumerate() {
            *b = u8::from_str_radix(e.get(2 * i..2 * i + 2)?, 16).ok()?;
        }
        h.update(raw);
        n += 1;
    }
    let hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
    Some(format!("{hex}-{n}"))
}

#[derive(Clone)]
pub struct Store {
    client: Client,
    pub target: S3Target,
    default_tags: Vec<(String, String)>,
    jobs: usize,
    timeouts: Timeouts,
}

impl Store {
    pub async fn new(args: &CloudArgs, jobs: usize) -> std::result::Result<Store, CloudError> {
        let target = S3Target::parse(&args.destination).map_err(|e| CloudError::Other(e.to_string()))?;
        let max_attempts = max_attempts_from_env().map_err(|e| CloudError::Other(e.to_string()))?;
        let timeouts = Timeouts::new(args.read_timeout);
        let region = aws_config::meta::region::RegionProviderChain::default_provider().or_else("us-east-1");
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest()).region(region);
        if let Some(p) = &args.aws_profile {
            loader = loader.profile_name(p);
        }
        // An explicit TimeoutConfig replaces the BehaviorVersion default
        // (connect only), so every timeout is set here.
        loader = loader.timeout_config(timeouts.base()).retry_config(retry_config(max_attempts));
        let conf = loader.load().await;
        let mut b = aws_sdk_s3::config::Builder::from(&conf)
            // R2 does not accept the aws-chunked trailing checksums sent by default.
            .request_checksum_calculation(aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(aws_sdk_s3::config::ResponseChecksumValidation::WhenRequired)
            // One backup sends tens of thousands of requests: the default retry
            // quota (500 tokens, 5-10 per retry) would stop retrying after a
            // burst of transient errors. Every request is still bounded by
            // `max_attempts`.
            .retry_partition(
                aws_sdk_s3::config::retry::RetryPartition::custom("barman-cloud")
                    .token_bucket(aws_sdk_s3::config::retry::TokenBucket::unlimited())
                    .build(),
            );
        if let Some(ep) = &args.endpoint_url {
            b = b.endpoint_url(ep);
        }
        let style = args.addressing_style.as_deref();
        // boto3 uses path style for custom endpoints unless virtual is requested.
        if style == Some("path") || (args.endpoint_url.is_some() && style != Some("virtual")) {
            b = b.force_path_style(true);
        }
        Ok(Store {
            client: Client::from_conf(b.build()),
            target,
            default_tags: args.tags.clone(),
            jobs: jobs.max(1),
            timeouts,
        })
    }

    fn tags_for<'a>(&'a self, over: Option<&'a [(String, String)]>) -> &'a [(String, String)] {
        match over {
            Some(t) if !t.is_empty() => t,
            _ => &self.default_tags,
        }
    }

    fn bucket(&self) -> &str {
        &self.target.bucket
    }

    /// Underlying SDK client (used by tests and low-level callers).
    pub fn client(&self) -> &Client {
        &self.client
    }

    pub async fn put(&self, key: &str, bytes: Bytes, tags: Option<&[(String, String)]>) -> Result<()> {
        self.put_inner(key, bytes, tags, false).await
    }

    /// Puts only if the key does not exist; otherwise `Err(CloudError::Exists)`.
    pub async fn put_if_absent(&self, key: &str, bytes: Bytes, tags: Option<&[(String, String)]>) -> Result<()> {
        self.put_inner(key, bytes, tags, true).await
    }

    async fn put_inner(&self, key: &str, bytes: Bytes, tags: Option<&[(String, String)]>, absent: bool) -> Result<()> {
        let tagging = tagging(self.tags_for(tags));
        for attempt in 0..2 {
            let mut req = self
                .client
                .put_object()
                .bucket(self.bucket())
                .key(key)
                .body(ByteStream::from(bytes.clone()))
                .set_tagging(tagging.clone());
            if absent {
                req = req.if_none_match("*");
            }
            match req.customize().config_override(self.timeouts.upload_override(bytes.len())).send().await {
                Ok(_) => return Ok(()),
                Err(e) => match error_code(&e).as_deref() {
                    Some("PreconditionFailed") => {
                        return Err(CloudError::Exists(format!(
                            "Object {key} already exists in bucket {}",
                            self.bucket()
                        )))
                    }
                    // 409 on concurrent conditional writes: retry once
                    Some("ConditionalRequestConflict") if attempt == 0 => continue,
                    _ => return Err(classify(&format!("put {key}"), e)),
                },
            }
        }
        unreachable!()
    }

    pub async fn get_stream(&self, key: &str) -> Result<impl AsyncRead + Send + Unpin> {
        let out = self
            .client
            .get_object()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await
            .map_err(|e| classify(&format!("get {key}"), e))?;
        Ok(out.body.into_async_read())
    }

    pub async fn head(&self, key: &str) -> Result<Option<u64>> {
        match self.client.head_object().bucket(self.bucket()).key(key).send().await {
            Ok(o) => Ok(Some(o.content_length().unwrap_or(0).max(0) as u64)),
            Err(SdkError::ServiceError(se)) if se.raw().status().as_u16() == 404 => Ok(None),
            Err(e) => Err(classify(&format!("head {key}"), e)),
        }
    }

    /// `head_bucket` like `S3CloudInterface._check_bucket_existence`:
    /// `Ok(false)` for 404, an error for permission problems and network failures.
    pub async fn bucket_exists(&self) -> Result<bool> {
        match self.client.head_bucket().bucket(self.bucket()).send().await {
            Ok(_) => Ok(true),
            Err(SdkError::ServiceError(se)) => match se.raw().status().as_u16() {
                404 => Ok(false),
                403 => Err(CloudError::Other(format!(
                    "Permission denied when accessing bucket '{}'. Verify that the configured credentials have sufficient permissions",
                    self.bucket()
                ))),
                400 => Err(CloudError::Other(format!(
                    "Bad request when accessing bucket '{}'. This may indicate invalid or misconfigured credentials",
                    self.bucket()
                ))),
                code => Err(CloudError::Other(format!("head bucket '{}': HTTP {code}", self.bucket()))),
            },
            Err(e) => Err(classify("head bucket", e)),
        }
    }

    /// `S3CloudInterface._create_bucket`: private ACL, location constraint
    /// outside us-east-1.
    pub async fn create_bucket(&self) -> Result<()> {
        use aws_sdk_s3::types::{BucketCannedAcl, BucketLocationConstraint, CreateBucketConfiguration};
        let region = self.client.config().region().map(|r| r.to_string()).unwrap_or_else(|| "us-east-1".into());
        crate::log::info(&format!("Bucket '{}' does not exist, creating it on region '{region}'", self.bucket()));
        let mut req = self.client.create_bucket().bucket(self.bucket()).acl(BucketCannedAcl::Private);
        if region != "us-east-1" {
            req = req.create_bucket_configuration(
                CreateBucketConfiguration::builder()
                    .location_constraint(BucketLocationConstraint::from(region.as_str()))
                    .build(),
            );
        }
        req.send().await.map_err(|e| classify("create bucket", e))?;
        Ok(())
    }

    /// Lists keys under `prefix`. With a delimiter, common prefixes are
    /// returned as entries with a trailing-delimiter key and size 0.
    pub async fn list(&self, prefix: &str, delimiter: Option<&str>) -> Result<Vec<Entry>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let r = self
                .client
                .list_objects_v2()
                .bucket(self.bucket())
                .prefix(prefix)
                .set_delimiter(delimiter.map(str::to_string))
                .set_continuation_token(token.take())
                .send()
                .await
                .map_err(|e| classify(&format!("list {prefix}"), e))?;
            for p in r.common_prefixes() {
                if let Some(k) = p.prefix() {
                    out.push(Entry { key: k.to_string(), size: 0 });
                }
            }
            for o in r.contents() {
                if let Some(k) = o.key() {
                    out.push(Entry { key: k.to_string(), size: o.size().unwrap_or(0).max(0) as u64 });
                }
            }
            if r.is_truncated().unwrap_or(false) {
                token = r.next_continuation_token().map(str::to_string);
                if token.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        Ok(out)
    }

    /// Deletes `keys` in batches of at most 1000 through [`delete_batch`](Self::delete_batch)
    /// (Content-MD5, MissingContentMD5 fallback); the first per-object
    /// failure is returned as an error.
    pub async fn delete_many(&self, keys: &[String]) -> Result<()> {
        for batch in keys.chunks(MAX_DELETE_BATCH_SIZE) {
            if let Some(f) = self.delete_batch(batch).await?.into_iter().next() {
                return Err(CloudError::Other(format!("delete {}: {} {}", f.key, f.code, f.message)));
            }
        }
        Ok(())
    }

    /// One `DeleteObjects` request (quiet mode), sent with a `Content-MD5`
    /// header. `Ok` holds the per-object failures; `Err` is a failed request.
    /// When the store rejects the request for a missing Content-MD5 (code
    /// `MissingContentMD5`, or "content-md5" in the message), the keys are
    /// deleted one at a time like the original's fallback: the first failure
    /// is reported (with `bulk == false`) and the rest of the batch is not
    /// attempted.
    pub async fn delete_batch(&self, keys: &[String]) -> Result<Vec<DeleteFailure>> {
        if keys.len() > MAX_DELETE_BATCH_SIZE {
            return Err(CloudError::Other("Max batch size exceeded".into()));
        }
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let objs = keys
            .iter()
            .map(|k| ObjectIdentifier::builder().key(k).build().map_err(|e| CloudError::Other(e.to_string())))
            .collect::<Result<Vec<_>>>()?;
        let del = Delete::builder()
            .set_objects(Some(objs))
            .quiet(true)
            .build()
            .map_err(|e| CloudError::Other(e.to_string()))?;
        let res = self
            .client
            .delete_objects()
            .bucket(self.bucket())
            .delete(del)
            .customize()
            .interceptor(ContentMd5)
            .send()
            .await;
        match res {
            Ok(r) => Ok(r
                .errors()
                .iter()
                .map(|e| DeleteFailure {
                    key: e.key().unwrap_or("").to_string(),
                    code: e.code().unwrap_or("").to_string(),
                    message: e.message().unwrap_or("").to_string(),
                    bulk: true,
                })
                .collect()),
            Err(e) if missing_content_md5(&e) => {
                for key in keys {
                    crate::log::warning(&format!(
                        "Bulk delete failed with 'MissingContentMD5'. Falling back to deleting this file individually: {key}."
                    ));
                    if let Err(e) = self.client.delete_object().bucket(self.bucket()).key(key).send().await {
                        let (code, message) = match &e {
                            SdkError::ServiceError(se) => (
                                // botocore falls back to the HTTP status when there is no code
                                se.err().code().map_or_else(|| se.raw().status().as_u16().to_string(), str::to_string),
                                se.err().message().unwrap_or("").to_string(),
                            ),
                            // timeouts, connection and other non-service errors:
                            // empty code, the classified message with its causes
                            _ => (String::new(), classify(&format!("DeleteObject {key}"), e).to_string()),
                        };
                        return Ok(vec![DeleteFailure { key: key.clone(), code, message, bulk: false }]);
                    }
                }
                Ok(vec![])
            }
            Err(e) => Err(classify("DeleteObjects", e)),
        }
    }

    /// `_check_object_lock`: `Some(reason)` when the object has an active
    /// retention or a legal hold (`HeadObject`).
    pub async fn object_lock(&self, key: &str) -> Result<Option<String>> {
        use aws_sdk_s3::types::ObjectLockLegalHoldStatus;
        let r = self
            .client
            .head_object()
            .bucket(self.bucket())
            .key(key)
            .send()
            .await
            .map_err(|e| classify(&format!("HeadObject {key}"), e))?;
        if let Some(until) = r.object_lock_retain_until_date() {
            let until_t = SystemTime::try_from(*until).unwrap_or(SystemTime::UNIX_EPOCH);
            if until_t > SystemTime::now() {
                return Ok(Some(format!("Object is locked and can't be deleted until {until}")));
            }
        }
        if r.object_lock_legal_hold_status() == Some(&ObjectLockLegalHoldStatus::On) {
            return Ok(Some("Object has a legal hold and can't be deleted until the legal hold is removed".into()));
        }
        Ok(None)
    }

    /// Starts a multipart upload whose parts (except the last) are exactly `part_size` bytes.
    pub async fn multipart(&self, key: &str, part_size: usize, tags: &[(String, String)]) -> Result<MultipartWriter> {
        if part_size < MIN_CHUNK_SIZE {
            return Err(CloudError::Other(format!("part size {part_size} is below the minimum {MIN_CHUNK_SIZE}")));
        }
        let tags = if tags.is_empty() { &self.default_tags[..] } else { tags };
        let r = self
            .client
            .create_multipart_upload()
            .bucket(self.bucket())
            .key(key)
            .set_tagging(tagging(tags))
            .send()
            .await
            .map_err(|e| classify(&format!("create multipart {key}"), e))?;
        let upload_id = r.upload_id().ok_or_else(|| CloudError::Other("no upload id returned".into()))?.to_string();
        Ok(MultipartWriter {
            client: self.client.clone(),
            bucket: self.target.bucket.clone(),
            key: key.to_string(),
            upload_id,
            part_size,
            timeouts: self.timeouts,
            complete_read: None,
            buf: BytesMut::new(),
            next_part: 1,
            total: 0,
            sem: Arc::new(Semaphore::new(self.jobs)),
            tasks: JoinSet::new(),
            done: Vec::new(),
            closed: false,
            start_time: SystemTime::now(),
        })
    }
}

type PartResult = Result<(u32, String, SystemTime, SystemTime)>;

pub struct MultipartWriter {
    client: Client,
    bucket: String,
    key: String,
    upload_id: String,
    part_size: usize,
    timeouts: Timeouts,
    /// Test hook: CompleteMultipartUpload read timeout instead of [`Timeouts::complete`].
    complete_read: Option<Duration>,
    /// At most `part_size` bytes: a part is cut as soon as it is full.
    buf: BytesMut,
    next_part: u32,
    total: u64,
    sem: Arc<Semaphore>,
    tasks: JoinSet<PartResult>,
    /// Completed parts: (number, etag, start, end).
    done: Vec<(u32, String, SystemTime, SystemTime)>,
    /// True once finished or aborted; otherwise Drop aborts the upload.
    closed: bool,
    start_time: SystemTime,
}

impl MultipartWriter {
    /// Buffers `buf`; every time exactly `part_size` bytes are available a part is uploaded.
    /// On error the upload is aborted and the writer must not be used further.
    pub async fn write(&mut self, buf: &[u8]) -> Result<()> {
        if self.closed {
            return Err(CloudError::Other("multipart writer is closed".into()));
        }
        match self.write_inner(buf).await {
            Ok(()) => Ok(()),
            Err(e) => {
                self.abort_inner().await;
                Err(e)
            }
        }
    }

    pub fn upload_id(&self) -> &str {
        &self.upload_id
    }

    /// Test hook: read timeout of CompleteMultipartUpload attempts (normally
    /// [`Timeouts::complete`], at least 15 minutes).
    #[doc(hidden)]
    pub fn set_complete_read_timeout(&mut self, read: Duration) {
        self.complete_read = Some(read);
    }

    /// Collects finished part tasks without waiting; returns the first failure.
    fn reap(&mut self) -> Result<()> {
        while let Some(r) = self.tasks.try_join_next() {
            let r = r.map_err(|e| CloudError::Other(format!("upload task failed: {e}")))??;
            self.done.push(r);
        }
        Ok(())
    }

    async fn write_inner(&mut self, buf: &[u8]) -> Result<()> {
        self.total += buf.len() as u64;
        if self.total > MAX_ARCHIVE_SIZE {
            return Err(CloudError::Other(format!("object exceeds the maximum size of {MAX_ARCHIVE_SIZE} bytes")));
        }
        let mut rest = buf;
        while !rest.is_empty() {
            if self.buf.capacity() < self.part_size {
                // One allocation per part: filling it never regrows/copies,
                // and the frozen part keeps that allocation to itself.
                self.buf.reserve(self.part_size);
            }
            let n = (self.part_size - self.buf.len()).min(rest.len());
            self.buf.extend_from_slice(&rest[..n]);
            rest = &rest[n..];
            if self.buf.len() == self.part_size {
                let part = std::mem::take(&mut self.buf).freeze();
                self.spawn_part(part).await?;
            }
        }
        Ok(())
    }

    async fn spawn_part(&mut self, data: Bytes) -> Result<()> {
        if self.next_part as usize > MAX_CHUNKS_PER_FILE {
            return Err(CloudError::Other(format!("more than {MAX_CHUNKS_PER_FILE} parts; increase the part size")));
        }
        // Surface failures of earlier parts before accepting more data.
        self.reap()?;
        // Bounds in-flight memory to `jobs` parts.
        let permit = self.sem.clone().acquire_owned().await.map_err(|e| CloudError::Other(e.to_string()))?;
        self.reap()?;
        let n = self.next_part;
        self.next_part += 1;
        let (client, bucket, key, uid) =
            (self.client.clone(), self.bucket.clone(), self.key.clone(), self.upload_id.clone());
        let timeouts = self.timeouts.upload_override(data.len());
        self.tasks.spawn(async move {
            let _permit = permit;
            let start = SystemTime::now();
            let r = client
                .upload_part()
                .bucket(bucket)
                .key(&key)
                .upload_id(uid)
                .part_number(n as i32)
                // `Bytes` body: retries re-send the same bytes
                .body(ByteStream::from(data))
                .customize()
                .config_override(timeouts)
                .send()
                .await
                .map_err(|e| classify(&format!("upload part {n} of {key}"), e))?;
            let etag = r.e_tag().ok_or_else(|| CloudError::Other("no etag returned".into()))?.to_string();
            Ok((n, etag, start, SystemTime::now()))
        });
        Ok(())
    }

    /// Uploads the remainder, verifies part sizes via ListParts and completes the upload.
    pub async fn finish(mut self) -> Result<UploadStats> {
        self.finish_ref().await
    }

    /// [`finish`](Self::finish) through a reference, so the caller still owns
    /// the writer (and can [`abort`](Self::abort) it) if this future is
    /// dropped before completion.
    pub async fn finish_ref(&mut self) -> Result<UploadStats> {
        match self.finish_inner().await {
            Ok(s) => Ok(s),
            Err(e) => {
                self.abort_inner().await;
                Err(e)
            }
        }
    }

    async fn finish_inner(&mut self) -> Result<UploadStats> {
        if !self.buf.is_empty() || self.next_part == 1 {
            let rest = self.buf.split().freeze();
            self.spawn_part(rest).await?;
        }
        while let Some(r) = self.tasks.join_next().await {
            let r = r.map_err(|e| CloudError::Other(format!("upload task failed: {e}")))??;
            self.done.push(r);
        }
        let mut parts = BTreeMap::new();
        let mut completed = Vec::new();
        for (n, etag, s, e) in std::mem::take(&mut self.done) {
            parts.insert(n, (s, e));
            completed.push((n, etag));
        }
        completed.sort_by_key(|(n, _)| *n);

        let verified = self.list_part_sizes().await?;
        let count = completed.len();
        let ok = verified.len() == count
            && verified.iter().take(count - 1).all(|s| *s == self.part_size as u64)
            && verified.last().is_some_and(|s| *s <= self.part_size as u64);
        if !ok {
            return Err(CloudError::Other(format!("uploaded part sizes are not uniform: {verified:?}")));
        }

        let expected_etag = multipart_etag(completed.iter().map(|(_, e)| e.as_str()));
        let cmu = CompletedMultipartUpload::builder()
            .set_parts(Some(
                completed
                    .into_iter()
                    .map(|(n, etag)| CompletedPart::builder().part_number(n as i32).e_tag(etag).build())
                    .collect(),
            ))
            .build();
        let timeouts = match self.complete_read {
            Some(read) => Timeouts::config(CONNECT_TIMEOUT, read),
            None => self.timeouts.complete(count),
        };
        let res = self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&self.upload_id)
            .multipart_upload(cmu)
            .customize()
            .config_override(aws_sdk_s3::config::Builder::new().timeout_config(timeouts))
            .send()
            .await;
        if let Err(e) = res {
            let err = classify(&format!("complete multipart {}", self.key), e);
            // An attempt may have committed the upload before failing (timed
            // out response, dropped connection): its retry then gets
            // NoSuchUpload. Accept only the object this upload produces.
            if !self.completed_object_matches(expected_etag.as_deref()).await {
                return Err(err);
            }
            crate::log::warning(&format!(
                "CompleteMultipartUpload of {} failed ({err}), but the object is in place with the expected ETag and size",
                self.key
            ));
        }
        self.closed = true;
        Ok(UploadStats {
            start_time: self.start_time,
            end_time: SystemTime::now(),
            parts,
            size: self.total,
            verified_part_sizes: verified,
        })
    }

    /// Reconciliation after a failed CompleteMultipartUpload: `true` iff the
    /// key holds an object whose ETag is the multipart ETag computed from this
    /// upload's part ETags (MD5 of the part MD5s + `-<parts>`, the S3 and R2
    /// rule) and whose size is the number of bytes written. The ETag depends
    /// on every part's content and on the part boundaries, so an older object
    /// at the key matches only if it is byte-for-byte this upload's content.
    /// Unpredictable part ETags or a failed HEAD give `false`.
    async fn completed_object_matches(&self, expected_etag: Option<&str>) -> bool {
        let Some(expected) = expected_etag else { return false };
        match self.client.head_object().bucket(&self.bucket).key(&self.key).send().await {
            Ok(o) => {
                o.e_tag().is_some_and(|e| e.trim_matches('"').eq_ignore_ascii_case(expected))
                    && o.content_length() == Some(self.total as i64)
            }
            Err(_) => false,
        }
    }

    async fn list_part_sizes(&self) -> Result<Vec<u64>> {
        let mut sizes = Vec::new();
        let mut marker: Option<String> = None;
        loop {
            let r = self
                .client
                .list_parts()
                .bucket(&self.bucket)
                .key(&self.key)
                .upload_id(&self.upload_id)
                .set_part_number_marker(marker.take())
                .send()
                .await
                .map_err(|e| classify("list parts", e))?;
            sizes.extend(r.parts().iter().map(|p| p.size().unwrap_or(0).max(0) as u64));
            if r.is_truncated().unwrap_or(false) {
                marker = r.next_part_number_marker().map(str::to_string);
                if marker.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        Ok(sizes)
    }

    async fn abort_inner(&mut self) {
        self.closed = true;
        self.tasks.abort_all();
        while self.tasks.join_next().await.is_some() {}
        let _ = self
            .client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(&self.key)
            .upload_id(&self.upload_id)
            .send()
            .await;
    }

    /// Aborts the upload, discarding all uploaded parts.
    pub async fn abort(mut self) {
        self.abort_inner().await;
    }
}

impl Drop for MultipartWriter {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        // Part tasks are aborted when `tasks` (a JoinSet) is dropped; the
        // server-side upload is aborted from a detached task.
        if let Ok(h) = tokio::runtime::Handle::try_current() {
            let (c, b, k, u) = (self.client.clone(), self.bucket.clone(), self.key.clone(), self.upload_id.clone());
            self.tasks.abort_all();
            h.spawn(async move {
                let _ = c.abort_multipart_upload().bucket(b).key(k).upload_id(u).send().await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_attempts_env() {
        assert_eq!(parse_max_attempts(None).unwrap(), 10);
        assert_eq!(parse_max_attempts(Some(" 3 ")).unwrap(), 3);
        assert!(parse_max_attempts(Some("0")).is_err());
        assert!(parse_max_attempts(Some("101")).is_err());
        assert!(parse_max_attempts(Some("x")).is_err());
    }

    #[test]
    fn default_timeouts() {
        let t = Timeouts::new(None);
        let base = t.base();
        assert_eq!(base.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(base.read_timeout(), Some(Duration::from_secs(60)));
        assert_eq!(base.operation_attempt_timeout(), Some(Duration::from_secs(80)));
        assert_eq!(base.operation_timeout(), None);
        // a default 21 MiB part (2 * 100 GiB / 10000): 60 s + 82 s at 256 KiB/s -> 90 s
        let up = t.upload(21_474_836);
        assert_eq!(up.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(up.read_timeout(), Some(Duration::from_secs(60 + 90)));
        assert_eq!(up.operation_attempt_timeout(), Some(Duration::from_secs(10 + 150 + 10)));
        // small bodies share the base timeouts (and connection pool)
        assert_eq!(t.upload(0), base);
        assert_eq!(t.upload(1).read_timeout(), Some(Duration::from_secs(90)));
        // --read-timeout keeps its meaning for requests without a body
        let t = Timeouts::new(Some(5));
        assert_eq!(t.base().read_timeout(), Some(Duration::from_secs(5)));
        assert_eq!(t.upload(16 << 20).read_timeout(), Some(Duration::from_secs(5 + 90)));
    }

    #[test]
    fn complete_timeouts() {
        let t = Timeouts::new(None);
        // 10000 parts: 15 min + 500 s -> 1400 s -> 24 min read
        let c = t.complete(10_000);
        assert_eq!(c.connect_timeout(), Some(Duration::from_secs(10)));
        assert_eq!(c.read_timeout(), Some(Duration::from_secs(24 * 60)));
        assert_eq!(c.operation_attempt_timeout(), Some(Duration::from_secs(10 + 24 * 60 + 10)));
        assert_eq!(t.complete(1).read_timeout(), Some(Duration::from_secs(16 * 60)));
        // a longer --read-timeout is kept
        assert_eq!(Timeouts::new(Some(3600)).complete(0).read_timeout(), Some(Duration::from_secs(3600)));
        assert_eq!(Timeouts::new(Some(2)).complete(0).read_timeout(), Some(COMPLETE_MIN_READ));
    }

    #[test]
    fn multipart_etags() {
        // md5("a") / md5("b"); md5(raw1 || raw2) computed with Python hashlib
        let a = "\"0cc175b9c0f1b6a831c399e269772661\"";
        let b = "92eb5ffee6ae2fec3ad71c777531578f";
        assert_eq!(multipart_etag([a, b]).as_deref(), Some("96e024ba2074fe77e8e965ba43a704be-2"));
        assert_eq!(multipart_etag([a]).unwrap().rsplit_once('-').unwrap().1, "1");
        assert_eq!(multipart_etag(["\"abc\""]), None);
        assert_eq!(multipart_etag(["zz175b9c0f1b6a831c399e269772661z"]), None);
    }

    #[test]
    fn retries() {
        let r = retry_config(10);
        assert_eq!(r.max_attempts(), 10);
        assert_eq!(r.mode(), aws_config::retry::RetryMode::Standard);
        assert_eq!(r.max_backoff(), Duration::from_secs(20));
    }
}
