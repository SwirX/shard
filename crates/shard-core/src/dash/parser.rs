//! MPEG-DASH Media Presentation Description (`.mpd`) parsing.
//!
//! A DASH presentation is an XML document describing periods, adaptation
//! sets and representations. The parser shares the HLS philosophy: pick out
//! the fields the downloader needs, tolerate unknown elements and attributes,
//! and reject documents that are not an MPD at all.

use quick_xml::events::Event;
use quick_xml::Reader;
use std::collections::HashMap;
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

/// A parsed Media Presentation Description.
#[derive(Debug, Clone, PartialEq)]
pub struct Manifest {
    /// Base URL declared by the manifest, when a `<BaseURL>` element is present.
    pub base_url: Option<String>,
    pub periods: Vec<Period>,
}

/// One `<Period>` with its adaptation sets.
#[derive(Debug, Clone, PartialEq)]
pub struct Period {
    pub id: Option<String>,
    pub duration_seconds: Option<f64>,
    pub adaptation_sets: Vec<AdaptationSet>,
}

/// A `<AdaptationSet>` grouping representations of one media type.
#[derive(Debug, Clone, PartialEq)]
pub struct AdaptationSet {
    pub content_type: Option<String>,
    pub mime_type: Option<String>,
    pub representations: Vec<Representation>,
}

/// A `<Representation>` variant of a media stream.
#[derive(Debug, Clone, PartialEq)]
pub struct Representation {
    pub id: Option<String>,
    pub bandwidth: Option<u64>,
    pub width: Option<u64>,
    pub height: Option<u64>,
    pub codecs: Option<String>,
}

pub fn parse(input: &str) -> Result<Manifest, ParseError> {
    let mut reader = Reader::from_str(input);
    reader.config_mut().trim_text(true);
    let mut manifest: Option<Manifest> = None;
    let mut periods = Vec::new();
    let mut current_period: Option<Period> = None;
    let mut current_adaptation: Option<AdaptationSet> = None;
    let mut current_representation: Option<Representation> = None;
    let mut in_base_url = false;

    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => match e.local_name().as_ref() {
                b"MPD" => {
                    manifest = Some(Manifest {
                        base_url: None,
                        periods: Vec::new(),
                    });
                }
                b"Period" => {
                    current_period = Some(parse_period_attrs(&e));
                }
                b"AdaptationSet" => {
                    current_adaptation = Some(parse_adaptation_attrs(&e));
                }
                b"Representation" => {
                    current_representation = Some(parse_representation_attrs(&e));
                }
                b"BaseURL" => in_base_url = true,
                _ => {}
            },
            Ok(Event::Empty(e)) => match e.local_name().as_ref() {
                b"Period" => {
                    periods.push(parse_period_attrs(&e));
                }
                b"AdaptationSet" => {
                    if let Some(period) = current_period.as_mut() {
                        period.adaptation_sets.push(parse_adaptation_attrs(&e));
                    }
                }
                b"Representation" => {
                    if let Some(set) = current_adaptation.as_mut() {
                        set.representations.push(parse_representation_attrs(&e));
                    }
                }
                _ => {}
            },
            Ok(Event::Text(t)) => {
                let text = t.unescape().unwrap_or_default().into_owned();
                if in_base_url
                    && let Some(m) = manifest.as_mut()
                    && m.base_url.is_none()
                    && let Some(trimmed) = non_empty(text)
                {
                    m.base_url = Some(trimmed);
                }
            }
            Ok(Event::End(e)) => match e.local_name().as_ref() {
                b"Period" => {
                    if let Some(period) = current_period.take() {
                        periods.push(period);
                    }
                }
                b"AdaptationSet" => {
                    if let Some(set) = current_adaptation.take()
                        && let Some(period) = current_period.as_mut()
                    {
                        period.adaptation_sets.push(set);
                    }
                }
                b"Representation" => {
                    if let Some(representation) = current_representation.take()
                        && let Some(set) = current_adaptation.as_mut()
                    {
                        set.representations.push(representation);
                    }
                }
                b"BaseURL" => in_base_url = false,
                _ => {}
            },
            Ok(Event::Eof) => break,
            Err(err) => return Err(ParseError(format!("malformed xml: {err}"))),
            _ => {}
        }
        buf.clear();
    }

    match manifest {
        Some(mut m) => {
            m.periods = periods;
            Ok(m)
        }
        None => Err(ParseError("missing MPD root element".to_string())),
    }
}

fn non_empty(text: String) -> Option<String> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn parse_period_attrs(e: &quick_xml::events::BytesStart) -> Period {
    let attrs = attr_map(e);
    Period {
        id: attrs.get("id").cloned(),
        duration_seconds: attrs
            .get("duration")
            .and_then(|value| parse_xml_duration(value).or_else(|| value.trim().parse().ok())),
        adaptation_sets: Vec::new(),
    }
}

/// Parse an ISO 8601 duration such as `PT1.5S`, `PT60S` or `PT1M30S` down to
/// seconds. Only the subset that appears in MPD period/target durations is
/// needed; a day-level clock prefix is tolerated by ignoring it.
fn parse_xml_duration(value: &str) -> Option<f64> {
    let rest = value.strip_prefix("PT")?;
    let mut seconds = 0.0;
    let mut minutes = 0.0;
    let mut hours = 0.0;
    // Walk the H/M/S components in order (e.g. "1M30S" -> 90s).
    for (i, token) in rest.split_inclusive(['H', 'M', 'S']).enumerate() {
        let number = token[..token.len() - 1].parse::<f64>().ok()?;
        match token.as_bytes().last() {
            Some(b'H') => hours = number,
            Some(b'M') => minutes = number,
            Some(b'S') => seconds = number,
            _ => {}
        }
        if i > 2 {
            return None;
        }
    }
    Some(hours * 3600.0 + minutes * 60.0 + seconds)
}

fn parse_adaptation_attrs(e: &quick_xml::events::BytesStart) -> AdaptationSet {
    let attrs = attr_map(e);
    AdaptationSet {
        content_type: attrs.get("contentType").cloned(),
        mime_type: attrs.get("mimeType").cloned(),
        representations: Vec::new(),
    }
}

fn parse_representation_attrs(e: &quick_xml::events::BytesStart) -> Representation {
    let attrs = attr_map(e);
    Representation {
        id: attrs.get("id").cloned(),
        bandwidth: attrs.get("bandwidth").and_then(|v| v.parse().ok()),
        width: attrs.get("width").and_then(|v| v.parse().ok()),
        height: attrs.get("height").and_then(|v| v.parse().ok()),
        codecs: attrs.get("codecs").cloned(),
    }
}

fn attr_map(e: &quick_xml::events::BytesStart) -> HashMap<String, String> {
    let mut map = HashMap::new();
    for attr in e.attributes().flatten() {
        let key = attr.key.local_name().as_ref().to_vec();
        let value = String::from_utf8_lossy(&attr.value).into_owned();
        map.insert(String::from_utf8_lossy(&key).into_owned(), value);
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_minimal_presentation() {
        let mpd = r#"<?xml version="1.0" encoding="UTF-8"?>
        <MPD xmlns="urn:mpeg:dash:schema:mpd:2011" type="static" minBufferTime="PT1.5S">
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT60S">
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        assert_eq!(manifest.base_url.as_deref(), Some("http://cdn.example.com/vod/"));
        assert_eq!(manifest.periods.len(), 1);
        assert_eq!(manifest.periods[0].duration_seconds, Some(60.0));
        assert!(manifest.periods[0].adaptation_sets.is_empty());
    }

    #[test]
    fn rejects_non_mpd_documents() {
        let err = parse("<html><body>not a manifest</body></html>").unwrap_err();
        assert_eq!(err.0, "missing MPD root element");
    }

    #[test]
    fn captures_adaptation_set_attributes() {
        let mpd = r#"<MPD>
          <Period>
            <AdaptationSet contentType="video" mimeType="video/mp4" />
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let set = &manifest.periods[0].adaptation_sets[0];
        assert_eq!(set.content_type.as_deref(), Some("video"));
        assert_eq!(set.mime_type.as_deref(), Some("video/mp4"));
        assert!(set.representations.is_empty());
    }

    #[test]
    fn parses_representations_under_an_adaptation_set() {
        let mpd = r#"<MPD>
          <Period>
            <AdaptationSet contentType="video" mimeType="video/mp4">
              <Representation id="v1" bandwidth="1500000" width="1920" height="1080" codecs="avc1.640028" />
              <Representation bandwidth="800000" width="1280" height="720" />
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let set = &manifest.periods[0].adaptation_sets[0];
        assert_eq!(set.representations.len(), 2);
        let first = &set.representations[0];
        assert_eq!(first.id.as_deref(), Some("v1"));
        assert_eq!(first.bandwidth, Some(1_500_000));
        assert_eq!(first.width, Some(1920));
        assert_eq!(first.height, Some(1080));
        assert_eq!(first.codecs.as_deref(), Some("avc1.640028"));
        let second = &set.representations[1];
        assert_eq!(second.id, None);
        assert_eq!(second.bandwidth, Some(800_000));
    }

    #[test]
    fn ignores_unknown_children() {
        let mpd = r#"<MPD xmlns="urn:mpeg:dash:schema:mpd:2011">
          <ProgramInformation><Title>ignored</Title></ProgramInformation>
          <Period id="p0" />
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        assert_eq!(manifest.periods.len(), 1);
        assert_eq!(manifest.periods[0].id.as_deref(), Some("p0"));
    }
}