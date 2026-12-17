mod common;

#[test]
fn minio_is_skipped_without_flag() {
    if std::env::var("BARMAN_RS_IT").is_err() {
        assert!(common::minio().is_none());
    }
}
