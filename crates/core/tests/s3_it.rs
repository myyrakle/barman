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
    assert_eq!(stats.verified_part_sizes, vec![5 * MIB as u64, 5 * MIB as u64, 5 * MIB as u64, 5 * MIB as u64, MIB as u64]);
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
    s.client()
        .abort_multipart_upload()
        .bucket(&env.bucket)
        .key(&key)
        .upload_id(w.upload_id())
        .send()
        .await
        .unwrap();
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
