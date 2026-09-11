//! HTTP Live Streaming playlist support, mirroring RFC 8216.

pub mod parser;

pub use parser::{EncryptionKey, ParseError, Playlist, PlaylistKind, Segment, Variant, parse};
