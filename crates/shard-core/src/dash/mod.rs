//! MPEG-DASH (.mpd) manifest support, mirroring the HLS resolver.

pub mod parser;

pub use parser::{AdaptationSet, DashManifest, ParseError, Period, Representation, parse};