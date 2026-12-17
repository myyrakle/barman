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
                });
            });
        }
    });
    PartFaultProxy { endpoint, seen }
}

/// Serves one connection (keep-alive) by forwarding each request to
/// `up`, unless `fault(head, body)` returns `(status, code)` to send instead.
fn proxy_conn(
    client: std::net::TcpStream,
    up: &str,
    fault: impl Fn(&[String], &[u8]) -> Option<(&'static str, &'static str)>,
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
        if let Some((status, code)) = fault(&head, &body) {
            let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>injected</Message></Error>");
            write!(
                client,
                "HTTP/1.1 {status}\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            )?;
            continue;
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
