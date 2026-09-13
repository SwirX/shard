//! HTTP Live Streaming playlist support, mirroring RFC 8216.

pub mod download;
pub mod parser;
pub mod segments;
pub mod variant;

#[cfg(test)]
pub mod test_server;

pub use download::{HlsOptions, HlsOutcome, HlsProgress, download_hls};
pub use parser::{EncryptionKey, ParseError, Playlist, PlaylistKind, Segment, Variant, parse};
pub use segments::resolve_segment_url;
pub use variant::select_variant;
