use thiserror::Error;

#[derive(Debug, Error)]
pub enum DownloadError {
    #[error("http request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    #[error("resume refused: {0}")]
    ResumeRefused(String),
    #[error("remote does not support byte ranges")]
    RangeUnsupported,
    #[error("http status {status} for {url}")]
    HttpStatus { status: u16, url: String },
    #[error("invalid header value: {0}")]
    InvalidHeader(#[from] http::header::InvalidHeaderValue),
    #[error("{0} chunks failed after exhausting retry attempts")]
    ChunksFailed(usize),
    #[error("download cancelled by user")]
    Canceled,
    #[error("insufficient disk space: {reason}")]
    InsufficientDiskSpace { reason: String },
    #[error("serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type DownloadResult<T> = Result<T, DownloadError>;
