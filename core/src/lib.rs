#![forbid(unsafe_code)]
#![allow(clippy::result_large_err)] // tonic::Status is intentionally the adapter error type.

pub mod clock;
pub mod command;
pub mod components;
pub mod config;
pub mod credit;
pub mod grpc;
pub mod id;
#[cfg(feature = "accounts")]
pub mod lan;
pub mod load_test;
pub mod matching;
pub mod metrics;
pub mod origin;
pub mod party;
pub mod placement;
pub mod profile;
pub mod proposal;
pub mod rating;
pub mod resources;
pub mod server;
pub mod session;
pub mod sha256;
pub mod simulation;
pub mod store;
pub mod transport;
pub mod world;

pub use config::ErpsConfig;
