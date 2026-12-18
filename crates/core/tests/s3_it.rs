mod common;

use barman_cloud_core::cloud_args::CloudArgs;
use barman_cloud_core::s3::{CloudError, Store};
use tokio::io::AsyncReadExt;

const MIB: usize = 1 << 20;

fn uniq(name: &str) -> String {
    let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
    format!("it-{name}-{n}")
}

async fn store(env: &common::MinioEnv, prefix: &str) -> Store {
    let args = CloudArgs {
        endpoint_url: Some(env.endpoint.clone()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}/{}", env.bucket, prefix),
        server_name: "srv".into(),
        ..Default::default()
    };
    Store::new(&args, 4).await.unwrap()
}

#[tokio::test]
async fn multipart_parts_equal_size() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("mp");
    let s = store(&env, &prefix).await;
    let key = format!("{prefix}/obj");
    let mut w = s.multipart(&key, 5 * MIB, &[]).await.unwrap();
    let chunk = vec![7u8; 3 * MIB];
    for _ in 0..7 {
        w.write(&chunk).await.unwrap();
    }
    let stats = w.finish().await.unwrap();
    assert_eq!(stats.size, 21 * MIB as u64);
    assert_eq!(stats.parts.len(), 5);
    // sizes as reported by ListParts right before CompleteMultipartUpload
    assert_eq!(
        stats.verified_part_sizes,
        vec![5 * MIB as u64, 5 * MIB as u64, 5 * MIB as u64, 5 * MIB as u64, MIB as u64]
    );
    assert_eq!(s.head(&key).await.unwrap(), Some(21 * MIB as u64));
    let mut body = Vec::new();
    s.get_stream(&key).await.unwrap().read_to_end(&mut body).await.unwrap();
    assert_eq!(body.len(), 21 * MIB);
    s.delete_many(&[key]).await.unwrap();
}

#[tokio::test]
async fn multipart_abort_leaves_no_object() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("abort");
    let s = store(&env, &prefix).await;
    let key = format!("{prefix}/obj");
    let mut w = s.multipart(&key, 5 * MIB, &[]).await.unwrap();
    w.write(&vec![1u8; 6 * MIB]).await.unwrap();
    w.abort().await;
    assert_eq!(s.head(&key).await.unwrap(), None);
    assert!(s.list(&prefix, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn put_get_list_delete_and_if_absent() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("basic");
    let s = store(&env, &prefix).await;
    let k = format!("{prefix}/a/x");
    s.put(&k, bytes::Bytes::from_static(b"hello"), None).await.unwrap();
    assert_eq!(s.head(&k).await.unwrap(), Some(5));
    let k2 = format!("{prefix}/b");
    s.put_if_absent(&k2, bytes::Bytes::from_static(b"1"), None).await.unwrap();
    assert!(matches!(s.put_if_absent(&k2, bytes::Bytes::from_static(b"2"), None).await, Err(CloudError::Exists(_))));
    let all = s.list(&format!("{prefix}/"), None).await.unwrap();
    assert_eq!(all.len(), 2);
    let top = s.list(&format!("{prefix}/"), Some("/")).await.unwrap();
    assert_eq!(top.len(), 2); // "a/" prefix + "b"
    assert!(matches!(s.get_stream(&format!("{prefix}/nope")).await, Err(CloudError::NotFound(_))));
    s.delete_many(&[k, k2]).await.unwrap();
    assert!(s.list(&prefix, None).await.unwrap().is_empty());
}

#[tokio::test]
async fn unreachable_endpoint_is_network_error() {
    let Some(env) = common::minio() else { return };
    let args = CloudArgs {
        endpoint_url: Some("http://127.0.0.1:1".into()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}/x", env.bucket),
        server_name: "srv".into(),
        ..Default::default()
    };
    let s = Store::new(&args, 1).await.unwrap();
    assert!(matches!(s.head("x").await, Err(CloudError::Network(_))));
}

async fn in_progress(s: &Store, bucket: &str, prefix: &str) -> usize {
    // MinIO ignores/mishandles the Prefix parameter here, so filter client-side.
    let r = s.client().list_multipart_uploads().bucket(bucket).send().await.unwrap();
    r.uploads().iter().filter(|u| u.key().is_some_and(|k| k.starts_with(prefix))).count()
}

#[tokio::test]
async fn part_failure_surfaces_from_later_write() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("fail");
    let s = store(&env, &prefix).await;
    let key = format!("{prefix}/obj");
    let mut w = s.multipart(&key, 5 * MIB, &[]).await.unwrap();
    // Kill the upload out-of-band so every subsequent part fails.
    s.client().abort_multipart_upload().bucket(&env.bucket).key(&key).upload_id(w.upload_id()).send().await.unwrap();
    let chunk = vec![3u8; 5 * MIB];
    let mut err = None;
    for _ in 0..8 {
        if let Err(e) = w.write(&chunk).await {
            err = Some(e);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(err.is_some(), "write never reported the failed part");
    assert!(w.write(&chunk).await.is_err(), "writer must be closed after an error");
    assert_eq!(in_progress(&s, &env.bucket, &prefix).await, 0);
}

#[tokio::test]
async fn dropped_writer_aborts_upload() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("drop");
    let s = store(&env, &prefix).await;
    let key = format!("{prefix}/obj");
    let mut w = s.multipart(&key, 5 * MIB, &[]).await.unwrap();
    w.write(&vec![1u8; 6 * MIB]).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(in_progress(&s, &env.bucket, &prefix).await, 1);
    drop(w);
    for _ in 0..50 {
        if in_progress(&s, &env.bucket, &prefix).await == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("multipart upload still in progress after drop");
}

// ------------------------------------------------- transient part failures

/// HTTP proxy in front of MinIO that answers the first `fail` UploadPart
/// requests with 500 InternalError / 503 SlowDown (alternating) after reading
/// the whole body, and records (part number, body length) of every
/// UploadPart request it sees.
struct PartFaultProxy {
    endpoint: String,
    seen: std::sync::Arc<std::sync::Mutex<Vec<(u32, usize, bool)>>>,
}

fn part_fault_proxy(upstream: &str, fail: usize) -> PartFaultProxy {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", l.local_addr().unwrap());
    let up = upstream.trim_start_matches("http://").trim_end_matches('/').to_string();
    let seen: Arc<Mutex<Vec<(u32, usize, bool)>>> = Arc::default();
    let failed = Arc::new(AtomicUsize::new(0));
    let seen2 = seen.clone();
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            let (up, seen, failed) = (up.clone(), seen2.clone(), failed.clone());
            std::thread::spawn(move || {
                let _ = proxy_conn(c, &up, |head, body| {
                    let fault = (|| {
                        let line = &head[0];
                        let part = line
                            .split(['?', '&', ' '])
                            .find_map(|kv| kv.strip_prefix("partNumber="))
                            .and_then(|n| n.parse::<u32>().ok());
                        let n = part.filter(|_| line.starts_with("PUT "))?;
                        let k = failed.fetch_add(1, Ordering::SeqCst);
                        let inject = k < fail;
                        seen.lock().unwrap().push((n, body.len(), inject));
                        inject.then_some({
                            if k % 2 == 0 {
                                ("500 Internal Server Error", "InternalError")
                            } else {
                                ("503 Slow Down", "SlowDown")
                            }
                        })
                    })();
                    fault.map_or(Action::Forward, |(status, code)| Action::Error(status, code))
                });
            });
        }
    });
    PartFaultProxy { endpoint, seen }
}

/// What [`proxy_conn`] does with a request.
enum Action {
    /// Forward to the upstream and relay the response.
    Forward,
    /// Answer with this status and S3 error code (not forwarded).
    Error(&'static str, &'static str),
    /// Wait, then forward and relay the response.
    DelayThenForward(std::time::Duration),
    /// Forward (the upstream acts on it), then never send the response:
    /// the connection stays open until the client gives up on it.
    ForwardThenHang,
    /// Forward, relay the response and record its status line.
    ForwardRecord(std::sync::Arc<std::sync::Mutex<Vec<String>>>),
}

/// Serves one connection (keep-alive) by handling each request as
/// `action(head, body)` says.
fn proxy_conn(
    client: std::net::TcpStream,
    up: &str,
    action: impl Fn(&[String], &[u8]) -> Action,
) -> std::io::Result<()> {
    use std::io::{BufRead, BufReader, Read, Write};
    let mut reader = BufReader::new(client.try_clone()?);
    let mut client = client;
    loop {
        let mut head: Vec<String> = vec![];
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Ok(());
            }
            if line == "\r\n" {
                break;
            }
            head.push(line);
        }
        let header = |name: &str| {
            head.iter().skip(1).find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
            })
        };
        assert!(header("transfer-encoding").is_none(), "chunked request bodies are not supported here");
        if header("expect").is_some_and(|v| v.eq_ignore_ascii_case("100-continue")) {
            client.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
        }
        let len: usize = header("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
        let mut body = vec![0; len];
        reader.read_exact(&mut body)?;
        let act = action(&head, &body);
        if let Action::Error(status, code) = &act {
            let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>injected</Message></Error>");
            write!(
                client,
                "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            )?;
            continue;
        }
        if let Action::DelayThenForward(d) = &act {
            std::thread::sleep(*d);
        }
        let mut upstream = std::net::TcpStream::connect(up)?;
        let mut req = head[0].clone();
        for l in &head[1..] {
            let k = l.split(':').next().unwrap_or("").trim().to_ascii_lowercase();
            if k == "connection" || k == "expect" {
                continue;
            }
            req.push_str(l);
        }
        req.push_str("Connection: close\r\n\r\n");
        upstream.write_all(req.as_bytes())?;
        upstream.write_all(&body)?;
        let mut resp = vec![];
        upstream.read_to_end(&mut resp)?;
        match &act {
            Action::ForwardThenHang => {
                let mut sink = [0u8; 4096];
                while matches!(reader.read(&mut sink), Ok(n) if n > 0) {}
                return Ok(());
            }
            Action::ForwardRecord(log) => {
                let line = resp.split(|b| *b == b'\r').next().unwrap_or_default();
                log.lock().unwrap().push(String::from_utf8_lossy(line).into_owned());
            }
            _ => {}
        }
        // MinIO closes after the response; tell the client to reconnect too.
        client.write_all(&resp)?;
        return Ok(());
    }
}

/// The first 5 UploadPart attempts fail with 500/503: the SDK retries them
/// (re-sending the same bytes) and the upload completes with equal parts
/// and the exact content.
#[tokio::test]
async fn multipart_survives_transient_part_errors() {
    let Some(env) = common::minio() else { return };
    let proxy = part_fault_proxy(&env.endpoint, 5);
    let prefix = uniq("retry");
    let args = CloudArgs {
        endpoint_url: Some(proxy.endpoint.clone()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}/{}", env.bucket, prefix),
        server_name: "srv".into(),
        ..Default::default()
    };
    let s = Store::new(&args, 2).await.unwrap();
    let key = format!("{prefix}/obj");
    // every part has distinct content: a retry that sent other bytes would show
    let data: Vec<u8> = (0..(17 * MIB)).map(|i| (i / MIB) as u8 ^ (i % 251) as u8).collect();
    let mut w = s.multipart(&key, 5 * MIB, &[]).await.unwrap();
    for c in data.chunks(MIB + 12345) {
        w.write(c).await.unwrap();
    }
    let stats = w.finish().await.unwrap();
    assert_eq!(stats.verified_part_sizes, vec![5 * MIB as u64, 5 * MIB as u64, 5 * MIB as u64, 2 * MIB as u64]);

    let seen = proxy.seen.lock().unwrap().clone();
    assert_eq!(seen.iter().filter(|(_, _, f)| *f).count(), 5, "{seen:?}");
    assert_eq!(seen.len(), 4 + 5, "each injected failure is retried once: {seen:?}");
    for (n, len, _) in &seen {
        assert_eq!(*len, if *n == 4 { 2 * MIB } else { 5 * MIB }, "part {n} body size");
    }

    let mut body = Vec::new();
    s.get_stream(&key).await.unwrap().read_to_end(&mut body).await.unwrap();
    assert!(body == data, "content differs after retries");
    s.delete_many(&[key]).await.unwrap();
}

// --------------------------------------------- CompleteMultipartUpload faults

/// Proxy in front of MinIO handing the n-th (0-based) CompleteMultipartUpload
/// request to `on_complete(n)`; everything else is forwarded. Returns the
/// endpoint and the number of Complete requests seen.
fn complete_proxy(
    upstream: &str,
    on_complete: impl Fn(usize) -> Action + Send + Sync + 'static,
) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", l.local_addr().unwrap());
    let up = upstream.trim_start_matches("http://").trim_end_matches('/').to_string();
    let count = Arc::new(AtomicUsize::new(0));
    let (count2, on_complete) = (count.clone(), Arc::new(on_complete));
    std::thread::spawn(move || {
        for c in l.incoming().flatten() {
            let (up, count, on_complete) = (up.clone(), count2.clone(), on_complete.clone());
            std::thread::spawn(move || {
                let _ = proxy_conn(c, &up, |head, _| {
                    let line = &head[0];
                    // POST /bucket/key?uploadId=... (CreateMultipartUpload is ?uploads)
                    if line.starts_with("POST ") && line.contains("uploadId=") {
                        on_complete(count.fetch_add(1, Ordering::SeqCst))
                    } else {
                        Action::Forward
                    }
                });
            });
        }
    });
    (endpoint, count)
}

async fn proxied_store(env: &common::MinioEnv, endpoint: &str, prefix: &str, read_timeout: u64) -> Store {
    let args = CloudArgs {
        endpoint_url: Some(endpoint.to_string()),
        cloud_provider: "aws-s3".into(),
        destination: format!("s3://{}/{}", env.bucket, prefix),
        server_name: "srv".into(),
        read_timeout: Some(read_timeout),
        ..Default::default()
    };
    Store::new(&args, 2).await.unwrap()
}

/// 12 MiB in 5 MiB parts, distinct content per part.
fn data_12m(seed: u8) -> Vec<u8> {
    (0..(12 * MIB)).map(|i| (i / MIB) as u8 ^ (i % 253) as u8 ^ seed).collect()
}

async fn upload(s: &Store, key: &str, data: &[u8], complete_read: Option<u64>) -> barman_cloud_core::s3::Result<u64> {
    let mut w = s.multipart(key, 5 * MIB, &[]).await?;
    if let Some(t) = complete_read {
        w.set_complete_read_timeout(std::time::Duration::from_secs(t));
    }
    for c in data.chunks(MIB + 777) {
        w.write(c).await?;
    }
    Ok(w.finish().await?.size)
}

async fn content(s: &Store, key: &str) -> Vec<u8> {
    let mut body = Vec::new();
    s.get_stream(key).await.unwrap().read_to_end(&mut body).await.unwrap();
    body
}

/// A slow CompleteMultipartUpload (store assembling many parts) is waited
/// for: the response comes after 6 s, three times the 2 s read timeout every
/// other request gets here, and is not retried.
#[tokio::test]
async fn slow_complete_is_waited_for() {
    let Some(env) = common::minio() else { return };
    let (ep, completes) =
        complete_proxy(&env.endpoint, |_| Action::DelayThenForward(std::time::Duration::from_secs(6)));
    let prefix = uniq("slowcomplete");
    let s = proxied_store(&env, &ep, &prefix, 2).await;
    let key = format!("{prefix}/obj");
    let data = data_12m(1);
    let t = std::time::Instant::now();
    assert_eq!(upload(&s, &key, &data, None).await.unwrap(), data.len() as u64);
    assert!(t.elapsed() >= std::time::Duration::from_secs(6));
    assert_eq!(completes.load(std::sync::atomic::Ordering::SeqCst), 1, "Complete must not be retried");
    assert!(content(&s, &key).await == data);
    s.delete_many(&[key]).await.unwrap();
}

/// The first CompleteMultipartUpload commits but its response never arrives:
/// the attempt times out, the retry gets NoSuchUpload, and the HEAD
/// reconciliation (multipart ETag + size) reports the upload as done.
#[tokio::test]
async fn committed_complete_with_lost_response_is_reconciled() {
    let Some(env) = common::minio() else { return };
    let statuses = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let st = statuses.clone();
    let (ep, completes) =
        complete_proxy(
            &env.endpoint,
            move |n| {
                if n == 0 {
                    Action::ForwardThenHang
                } else {
                    Action::ForwardRecord(st.clone())
                }
            },
        );
    let prefix = uniq("lostcomplete");
    let s = proxied_store(&env, &ep, &prefix, 2).await;
    let key = format!("{prefix}/obj");
    let data = data_12m(2);
    assert_eq!(upload(&s, &key, &data, Some(2)).await.unwrap(), data.len() as u64);
    assert_eq!(completes.load(std::sync::atomic::Ordering::SeqCst), 2);
    let statuses = statuses.lock().unwrap().clone();
    assert_eq!(statuses.len(), 1, "{statuses:?}");
    assert!(statuses[0].contains(" 404 "), "the retry must have met NoSuchUpload: {statuses:?}");
    assert_eq!(s.head(&key).await.unwrap(), Some(data.len() as u64));
    assert!(content(&s, &key).await == data);
    s.delete_many(&[key]).await.unwrap();
}

/// Reconciliation does not mistake an older object at the key for this
/// upload, even with the same size and number of parts: the Complete fails
/// with NoSuchUpload (never committed), the upload fails and is aborted, and
/// the older object is left as it was.
#[tokio::test]
async fn reconciliation_rejects_an_older_object() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("oldobj");
    let key = format!("{prefix}/obj");
    let direct = store(&env, &prefix).await;
    let old = data_12m(3);
    upload(&direct, &key, &old, None).await.unwrap();
    let (ep, completes) = complete_proxy(&env.endpoint, |_| Action::Error("404 Not Found", "NoSuchUpload"));
    let s = proxied_store(&env, &ep, &prefix, 2).await;
    let new = data_12m(4);
    let err = upload(&s, &key, &new, None).await.expect_err("an older object must not count as this upload");
    assert!(matches!(err, CloudError::NotFound(_)), "{err:?}");
    assert_eq!(completes.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(content(&direct, &key).await == old, "the older object must be untouched");
    assert_eq!(in_progress(&direct, &env.bucket, &prefix).await, 0, "the failed upload must be aborted");
    direct.delete_many(&[key]).await.unwrap();
}

/// The multipart ETag computed from the part ETags is what MinIO reports.
#[tokio::test]
async fn multipart_etag_matches_store() {
    let Some(env) = common::minio() else { return };
    let prefix = uniq("etag");
    let s = store(&env, &prefix).await;
    let key = format!("{prefix}/obj");
    let data = data_12m(5);
    upload(&s, &key, &data, None).await.unwrap();
    let parts: Vec<String> = data
        .chunks(5 * MIB)
        .map(|c| {
            use md5::Digest;
            md5::Md5::digest(c).iter().map(|b| format!("{b:02x}")).collect()
        })
        .collect();
    let expected = barman_cloud_core::s3::multipart_etag(parts.iter().map(String::as_str)).unwrap();
    let head = s.client().head_object().bucket(&env.bucket).key(&key).send().await.unwrap();
    assert_eq!(head.e_tag().unwrap().trim_matches('"'), expected);
    s.delete_many(&[key]).await.unwrap();
}
