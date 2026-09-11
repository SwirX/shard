//! HTTP Live Streaming playlist support, mirroring RFC 8216.

pub mod parser;
pub mod segments;
pub mod variant;

pub use parser::{EncryptionKey, ParseError, Playlist, PlaylistKind, Segment, Variant, parse};
pub use segments::resolve_segment_url;
pub use variant::select_variant;
