//! Monitoring blocks (`std/monitor.*`) and the statistics they share.

#[cfg(feature = "monitor-drift")]
pub(crate) mod drift;
#[cfg(any(
    feature = "monitor-profile",
    feature = "package",
    feature = "serve-http"
))]
pub(crate) mod profile;
#[cfg(feature = "monitor-drift")]
pub(crate) mod stats;
