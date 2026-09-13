//! HLS playlist parsing for `.m3u8` master and media documents.
//!
//! The parser is line-oriented and deliberately lenient about unknown tags:
//! forward streams add new `EXT-X-*` tags over time and an encoder that knows
//! them should not brick our reader. The `#EXTM3U` header however is required,
//! so a stray text file is rejected loudly instead of decoding to nothing.

use std::fmt;

/// Enumerated parse failure with a human-readable cause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError(pub String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParseError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlaylistKind {
    /// Renders top-level variant playlists to pick one stream from.
    Master,
    /// The directly downloadable media playlist.
    Media,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Playlist {
    pub kind: PlaylistKind,
    pub target_duration: Option<u64>,
    pub media_sequence: u64,
    pub end_list: bool,
    pub variants: Vec<Variant>,
    pub segments: Vec<Segment>,
    pub keys: Vec<EncryptionKey>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Variant {
    pub uri: String,
    pub bandwidth: u64,
    pub resolution: Option<(u64, u64)>,
    pub codecs: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Segment {
    pub uri: String,
    pub duration: f64,
    pub sequence: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptionKey {
    pub method: String,
    pub uri: Option<String>,
    pub iv: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
enum Pending {
    None,
    Variant(Variant),
    Segment(Segment),
}

pub fn parse(input: &str) -> Result<Playlist, ParseError> {
    let mut saw_header = false;
    let mut target_duration = None;
    let mut media_sequence = 0u64;
    let mut end_list = false;
    let mut variants = Vec::new();
    let mut segments = Vec::new();
    let mut keys = Vec::new();
    let mut pending = Pending::None;
    let mut next_sequence = 0u64;

    for raw_line in input.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(tag) = line.strip_prefix('#') {
            if tag == "EXTM3U" {
                saw_header = true;
                continue;
            }
            if tag == "EXT-X-ENDLIST" {
                end_list = true;
                continue;
            }
            if let Some(value) = tag.strip_prefix("EXT-X-TARGETDURATION:") {
                target_duration = Some(positive_integer(value, "EXT-X-TARGETDURATION")?);
                continue;
            }
            if let Some(value) = tag.strip_prefix("EXT-X-MEDIA-SEQUENCE:") {
                media_sequence = positive_integer(value, "EXT-X-MEDIA-SEQUENCE")?;
                next_sequence = media_sequence;
                continue;
            }
            if let Some(attrs) = tag.strip_prefix("EXT-X-STREAM-INF:") {
                pending = Pending::Variant(parse_variant(attrs)?);
                continue;
            }
            if let Some(value) = tag.strip_prefix("EXTINF:") {
                pending = Pending::Segment(Segment {
                    uri: String::new(),
                    duration: parse_duration(value)?,
                    sequence: 0,
                });
                continue;
            }
            if let Some(attrs) = tag.strip_prefix("EXT-X-KEY:") {
                keys.push(parse_key(attrs));
                continue;
            }
            continue;
        }
        match pending {
            Pending::Variant(mut variant) => {
                variant.uri = line.to_string();
                variants.push(variant);
            }
            Pending::Segment(mut segment) => {
                segment.uri = line.to_string();
                segment.sequence = next_sequence;
                segments.push(segment);
                next_sequence += 1;
            }
            Pending::None => {
                // A URI line with no preceding EXTINF still names a media
                // segment; some minimal encoders omit the tag entirely.
                segments.push(Segment {
                    uri: line.to_string(),
                    duration: 0.0,
                    sequence: next_sequence,
                });
                next_sequence += 1;
            }
        }
        pending = Pending::None;
    }

    if !saw_header {
        return Err(ParseError("missing #EXTM3U header".to_string()));
    }

    Ok(Playlist {
        kind: if variants.is_empty() {
            PlaylistKind::Media
        } else {
            PlaylistKind::Master
        },
        target_duration,
        media_sequence,
        end_list,
        variants,
        segments,
        keys,
    })
}

fn lookup<'a>(pairs: &'a [(String, String)], key: &str) -> Option<&'a str> {
    pairs
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.as_str())
}

fn parse_variant(attrs: &str) -> Result<Variant, ParseError> {
    let attributes = attribute_map(attrs);
    let bandwidth = lookup(&attributes, "BANDWIDTH")
        .ok_or_else(|| ParseError("EXT-X-STREAM-INF requires BANDWIDTH".to_string()))
        .and_then(|value| {
            value
                .parse::<u64>()
                .map_err(|_| ParseError(format!("invalid BANDWIDTH value {value:?}")))
        })?;
    let resolution = lookup(&attributes, "RESOLUTION").and_then(parse_resolution);
    let codecs = lookup(&attributes, "CODECS").map(|value| value.to_string());
    Ok(Variant {
        uri: String::new(),
        bandwidth,
        resolution,
        codecs,
    })
}

fn parse_key(attrs: &str) -> EncryptionKey {
    let attributes = attribute_map(attrs);
    EncryptionKey {
        method: lookup(&attributes, "METHOD").unwrap_or("NONE").to_string(),
        uri: lookup(&attributes, "URI").map(|value| value.to_string()),
        iv: lookup(&attributes, "IV").map(|value| value.to_string()),
    }
}

fn parse_duration(value: &str) -> Result<f64, ParseError> {
    let duration_text = value.split(',').next().unwrap_or("").trim();
    duration_text
        .parse::<f64>()
        .map_err(|_| ParseError(format!("invalid EXTINF duration {duration_text:?}")))
}

fn parse_resolution(value: &str) -> Option<(u64, u64)> {
    let (width, height) = value.split_once('x')?;
    Some((width.parse().ok()?, height.parse().ok()?))
}

fn positive_integer(value: &str, tag: &str) -> Result<u64, ParseError> {
    value
        .parse::<u64>()
        .map_err(|_| ParseError(format!("invalid {tag} value {value:?}")))
}

/// RFC 8216 attribute lists are comma separated `KEY=VALUE` pairs; values may
/// hold commas and colons inside quotes, so a quote-aware split is required.
fn attribute_map(section: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let mut token = String::new();
    let mut in_quotes = false;
    for ch in section.chars() {
        if ch == '"' {
            in_quotes = !in_quotes;
            token.push(ch);
        } else if ch == ',' && !in_quotes {
            push_pair(&mut pairs, std::mem::take(&mut token));
        } else {
            token.push(ch);
        }
    }
    push_pair(&mut pairs, token);
    pairs
}

fn push_pair(pairs: &mut Vec<(String, String)>, token: String) {
    let token = token.trim();
    if token.is_empty() {
        return;
    }
    let Some((key, value)) = token.split_once('=') else {
        return;
    };
    let key = key.trim().trim_matches('"');
    let value = value.trim().trim_matches('"');
    if !key.is_empty() && !value.is_empty() {
        pairs.push((key.to_string(), value.to_string()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_media_playlist_segment_by_segment() {
        let source = r#"#EXTM3U
#EXT-X-TARGETDURATION:10
#EXT-X-MEDIA-SEQUENCE:100
#EXTINF:9.009,Segment 01
seg01.ts
#EXTINF:9.009,Segment 02
seg02.ts
#EXT-X-ENDLIST
"#;
        let playlist = parse(source).unwrap();
        assert_eq!(playlist.kind, PlaylistKind::Media);
        assert_eq!(playlist.target_duration, Some(10));
        assert_eq!(playlist.media_sequence, 100);
        assert!(playlist.end_list);
        assert!(playlist.variants.is_empty());
        assert_eq!(playlist.segments.len(), 2);
        assert_eq!(playlist.segments[0].uri, "seg01.ts");
        assert_eq!(playlist.segments[0].duration, 9.009);
        assert_eq!(playlist.segments[0].sequence, 100);
        assert_eq!(playlist.segments[1].uri, "seg02.ts");
        assert_eq!(playlist.segments[1].sequence, 101);
    }

    #[test]
    fn parses_a_master_playlist_variant_table() {
        let source = r#"#EXTM3U
#EXT-X-STREAM-INF:BANDWIDTH=240000,RESOLUTION=854x480,CODECS="avc1.42c01e"
low.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=2400000,RESOLUTION=1920x1080,CODECS="avc1.640028"
high.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=140000,CODECS="mp4a.40.2"
audio.m3u8
"#;
        let playlist = parse(source).unwrap();
        assert_eq!(playlist.kind, PlaylistKind::Master);
        assert!(playlist.segments.is_empty());
        assert_eq!(playlist.variants.len(), 3);
        assert_eq!(playlist.variants[0].uri, "low.m3u8");
        assert_eq!(playlist.variants[0].bandwidth, 240_000);
        assert_eq!(playlist.variants[0].resolution, Some((854, 480)));
        assert_eq!(playlist.variants[1].resolution, Some((1920, 1080)));
        assert_eq!(playlist.variants[1].codecs.as_deref(), Some("avc1.640028"));
        assert_eq!(playlist.variants[2].resolution, None);
    }

    #[test]
    fn records_encryption_keys_in_order() {
        let source = r#"#EXTM3U
#EXT-X-KEY:METHOD=AES-128,URI="https://k.example/key.bin",IV=0x9c7db8778570d0573c7876a0f39e3e99
#EXTINF:4.0,
seg.ts
"#;
        let playlist = parse(source).unwrap();
        let key = &playlist.keys[0];
        assert_eq!(key.method, "AES-128");
        assert_eq!(key.uri.as_deref(), Some("https://k.example/key.bin"));
        assert_eq!(
            key.iv.as_deref(),
            Some("0x9c7db8778570d0573c7876a0f39e3e99")
        );
    }

    #[test]
    fn rejects_input_without_the_m3u8_header() {
        let err = parse("hello world").unwrap_err();
        assert!(err.0.contains("#EXTM3U"), "got: {err}");
    }

    #[test]
    fn tolerates_unknown_tags_and_bare_uri_lines() {
        let source = r#"#EXTM3U
#EXT-X-PROGRAM-DATE-TIME:2026-09-11T00:00:00Z
#EXT-X-CODECS:avc1
stray.ts
"#;
        let playlist = parse(source).unwrap();
        assert_eq!(playlist.kind, PlaylistKind::Media);
        assert_eq!(playlist.segments.len(), 1);
        assert_eq!(playlist.segments[0].uri, "stray.ts");
        assert_eq!(playlist.segments[0].duration, 0.0);
    }
}
