//! barman-cloud core library.
#![allow(dead_code)]

pub mod backup;
pub mod backup_info;
pub mod catalog;
pub mod delete;
pub mod log;
pub mod pg;
pub mod pyjson;
pub mod render;
pub mod cloud_args;
pub mod compression;
pub mod exclude;
pub mod exit;
pub mod pyliteral;
pub mod restore;
pub mod retention;
pub mod s3;
pub mod tar_read;
pub mod tar_write;
pub mod upload;
pub mod wal;
pub mod xlog;
