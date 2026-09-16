//! MPEG-DASH (.mpd) manifest support, mirroring the HLS resolver.

pub mod parser;

pub use parser::{AdaptationSet, Manifest, ParseError, Period, Representation, parse};