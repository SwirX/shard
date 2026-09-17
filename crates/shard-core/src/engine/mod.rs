pub mod checkpoint;
pub mod control;
pub mod disk;
pub mod dispatch;
pub mod error;
pub mod http;
pub mod manager;
pub mod manifest;
pub mod metadata;
pub mod planner;
pub mod progress;
pub mod rate;
pub mod resolution;
pub mod retry;
pub mod sockets;
pub mod stream;
pub mod verify;
pub mod worker;
pub mod writer;

#[cfg(test)]
pub mod test_server;

#[cfg(test)]
mod tests_pool;

pub use control::Controller;
pub use error::{DownloadError, DownloadResult};
pub use manager::{
    DownloadHandle, DownloadManager, DownloadOptions, DownloadOutcome, FiletypeRouting,
    OutcomeStatus,
};
pub use progress::ProgressEvent;
pub use rate::RateLimiter;
