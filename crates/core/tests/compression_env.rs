// separate binary: mutates process env, must not race with other tests
use barman_cloud_core::compression::*;

#[test]
fn invalid_env_values() {
    // single test touches these vars to avoid races with the others
    std::env::set_var(ENV_ZSTD_THREADS, "abc");
    assert!(compress_writer(Compression::Zstd, Vec::new(), None).is_err());
    std::env::set_var(ENV_ZSTD_THREADS, "2");
    std::env::set_var(ENV_ZSTD_LEVEL, "9999");
    assert!(compress_writer(Compression::Zstd, Vec::new(), None).is_err());
    std::env::set_var(ENV_ZSTD_LEVEL, "x");
    let e = compress_writer(Compression::Zstd, Vec::new(), None).err().unwrap();
    assert!(e.0.contains(ENV_ZSTD_LEVEL));
    std::env::remove_var(ENV_ZSTD_LEVEL);
}

