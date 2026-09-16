//! MPEG-DASH (.mpd) manifest support, mirroring the HLS resolver.

pub mod parser;

pub use parser::{
    AdaptationSet, DashManifest, ParseError, Period, Representation, SegmentList, parse,
    resolve_segments, DEFAULT_TARGET_HEIGHT,
};