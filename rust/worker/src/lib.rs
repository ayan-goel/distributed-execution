#[cfg(unix)]
pub mod agent;
#[cfg(unix)]
pub mod completion;
pub mod control;
#[cfg(unix)]
pub mod dataset_assignment;
#[cfg(unix)]
pub mod dataset_cache;
#[cfg(unix)]
pub mod dataset_cache_store;
#[cfg(unix)]
pub mod dataset_download;
#[cfg(unix)]
pub mod dataset_prepare;
#[cfg(unix)]
pub mod dataset_staging;
pub mod execution;
#[cfg(unix)]
pub mod finalization;
#[cfg(unix)]
pub mod gpu;
#[cfg(unix)]
pub mod journal;
#[cfg(unix)]
pub mod launch;
pub mod lease;
#[cfg(unix)]
pub mod log_assembler;
pub mod log_capture;
#[cfg(unix)]
pub mod log_delivery;
pub mod log_format;
#[cfg(unix)]
pub mod log_live;
#[cfg(unix)]
pub(crate) mod log_publish;
#[cfg(unix)]
pub mod log_spool;
#[cfg(unix)]
pub mod log_summary;
#[cfg(unix)]
pub mod metrics;
#[cfg(unix)]
pub mod outputs;
#[cfg(target_os = "linux")]
pub mod project_quota;
pub mod runtime;
pub mod supervisor;
#[cfg(unix)]
pub mod transfer;
#[cfg(unix)]
pub mod upload;

/// Shape check shared by assignment parsing and GPU discovery.
pub(crate) fn gpu_uuid(value: &str) -> bool {
    value.len() <= 68
        && value.strip_prefix("GPU-").is_some_and(|rest| {
            rest.len() >= 8 && rest.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-')
        })
}
