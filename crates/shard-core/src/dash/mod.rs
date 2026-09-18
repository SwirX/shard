//! MPEG-DASH (.mpd) manifest support, mirroring the HLS resolver.

pub mod parser;

pub use parser::{
    AdaptationSet, DEFAULT_TARGET_HEIGHT, DashManifest, ParseError, Period, Representation,
    SegmentList, parse, resolve_segments,
};
