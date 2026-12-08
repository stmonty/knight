//! Linux rollout sandboxes and a durable task queue with at-least-once delivery.
mod core;
mod store;
pub use core::{Lease, MAX_VALUE_BYTES, Status, Submit, Task};
use std::fmt;
pub use store::Queue;

#[derive(Debug)]
pub enum Error {
    Invalid(String),
    Conflict(String),
    Missing,
    Storage(String),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(s) | Self::Conflict(s) | Self::Storage(s) => f.write_str(s),
            Self::Missing => f.write_str("task not found"),
        }
    }
}
impl std::error::Error for Error {}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Storage(e.to_string())
    }
}
impl From<serde_json::Error> for Error {
    fn from(e: serde_json::Error) -> Self {
        Self::Storage(e.to_string())
    }
}
pub type Result<T> = std::result::Result<T, Error>;

pub mod sandbox;
