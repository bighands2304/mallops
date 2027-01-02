//! `std/external`: runs any external command as a block with user-declared ports through the
//! versioned file contract v1 (see `contract`), without Rust bindings (ADR-0003).

#[cfg(feature = "external")]
mod block;
pub(crate) mod config;
#[cfg(feature = "external")]
pub(crate) mod contract;
pub(crate) mod files;
#[cfg(feature = "external")]
pub(crate) mod process;
#[cfg(feature = "external")]
pub(crate) mod step;

#[cfg(feature = "external")]
pub(crate) use block::External;
#[cfg(all(feature = "external", feature = "package"))]
pub(crate) use block::{WritableOnDrop, argv, child_env, set_files_readonly};
