//! Client library for [Synapse](https://science.xyz/technologies/synapse) devices.
//!
//! ```no_run
//! # async fn run() -> synapse::Result<()> {
//! use synapse::{Device, DeviceOptions};
//!
//! let device = Device::new("10.0.0.5", DeviceOptions::default())?;
//! let info = device.info().await?;
//! println!("{} ({})", info.name, info.serial);
//!
//! device.start().await?;
//! device.stop().await?;
//! # Ok(())
//! # }
//! ```
//!
//! [`Device`] wraps the calls most clients need. Everything else in the
//! Synapse API is available on [`Device::rpc`], the generated gRPC client, and
//! the generated messages live in [`api`].

/// Messages and gRPC bindings generated from the `synapse-api` protos.
///
/// Regenerate with `cargo run -p codegen`; do not edit by hand.
#[allow(clippy::all, missing_docs, rustdoc::all)]
pub mod api {
    include!("api/synapse.rs");
}

mod api_version;
pub mod auth;
mod config;
mod device;
pub mod discover;
mod error;
mod files;
mod node;
#[cfg(feature = "tap")]
mod tap;
pub mod version;

pub use api_version::SYNAPSE_API_VERSION;
pub use auth::AuthChannel;
pub use config::Config;
pub use device::{DeployEvent, Device, DeviceOptions, DEFAULT_PORT};
pub use discover::{discover, DeviceAdvertisement, Discovery};
pub use error::{Error, Result};
pub use files::{DownloadOptions, Stamp, CHUNK_BYTES};
pub use node::Node;
#[cfg(feature = "tap")]
pub use tap::Tap;
