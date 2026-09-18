//! MPEG-DASH Media Presentation Description (`.mpd`) parsing.
//!
//! A DASH presentation is an XML document describing periods, adaptation
//! sets and representations. The parser shares the HLS philosophy: pick out
//! the fields the downloader needs, tolerate unknown elements and attributes,
//! and reject documents that are not an MPD at all.

use quick_xml::Reader;
use quick_xml::events::Event;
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
pub struct DashManifest {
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
    pub segment_template: Option<SegmentTemplate>,
    pub segment_list: Option<SegmentList>,
}

/// A `<SegmentTemplate>` describing segments via a pattern and duration.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentTemplate {
    /// Media pattern with `$Number$` / `$Time$` placeholders.
    pub media: Option<String>,
    /// `timescale` units per second; defaults to 1.
    pub timescale: u64,
    /// Nominal segment duration in `timescale` units.
    pub duration: Option<u64>,
    /// Value substituted for `$Number$` on the first segment.
    pub start_number: u64,
}

/// An explicit `<SegmentList>` enumerating every media segment by url,
/// used when the representation does not declare a segment template.
#[derive(Debug, Clone, PartialEq)]
pub struct SegmentList {
    /// Url of the init segment from an `<Initialization>` child, when present.
    pub initialization: Option<String>,
    /// The `media` attribute of each `<SegmentURL>` child, in order.
    pub segment_urls: Vec<String>,
}

pub fn parse(input: &str) -> Result<DashManifest, ParseError> {
    let mut reader = Reader::from_str(input);
    reader.config_mut().trim_text(true);
    let mut manifest: Option<DashManifest> = None;
    let mut periods = Vec::new();
    let mut current_period: Option<Period> = None;
    let mut current_adaptation: Option<AdaptationSet> = None;
    let mut current_representation: Option<Representation> = None;
    let mut current_segment_list: Option<SegmentList> = None;
    let mut in_segment_list = false;
    let mut in_base_url = false;

    let mut buf = Vec::new();
    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => match e.local_name().as_ref() {
                b"MPD" => {
                    manifest = Some(DashManifest {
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
                b"SegmentTemplate" => {
                    if let Some(representation) = current_representation.as_mut() {
                        representation.segment_template = Some(parse_segment_template_attrs(&e));
                    }
                }
                b"SegmentList" => {
                    current_segment_list = Some(SegmentList {
                        initialization: None,
                        segment_urls: Vec::new(),
                    });
                    in_segment_list = true;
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
                b"SegmentTemplate" => {
                    if let Some(representation) = current_representation.as_mut() {
                        representation.segment_template = Some(parse_segment_template_attrs(&e));
                    }
                }
                b"SegmentList" => {
                    let list = Some(SegmentList {
                        initialization: None,
                        segment_urls: Vec::new(),
                    });
                    if let Some(representation) = current_representation.as_mut() {
                        representation.segment_list = list;
                    }
                }
                b"SegmentURL" => {
                    let attrs = attr_map(&e);
                    if in_segment_list
                        && let Some(list) = current_segment_list.as_mut()
                        && let Some(media) = attrs.get("media").cloned()
                    {
                        list.segment_urls.push(media);
                    }
                }
                b"Initialization" => {
                    let attrs = attr_map(&e);
                    if in_segment_list && let Some(list) = current_segment_list.as_mut() {
                        list.initialization = attrs
                            .get("sourceURL")
                            .or_else(|| attrs.get("media"))
                            .cloned();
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
                b"SegmentList" => {
                    if let Some(list) = current_segment_list.take()
                        && let Some(representation) = current_representation.as_mut()
                    {
                        representation.segment_list = Some(list);
                    }
                    in_segment_list = false;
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

/// Default viewport height assumed when the caller has no resolution preference.
pub const DEFAULT_TARGET_HEIGHT: u64 = 720;

impl AdaptationSet {
    /// True when this set carries a video stream (by content type, mime type,
    /// or codecs hint); non-video sets (audio, subtitles) are skipped first.
    pub fn is_video(&self) -> bool {
        self.content_type
            .as_deref()
            .is_some_and(|t| t == "video" || t.contains("video"))
            || self
                .mime_type
                .as_deref()
                .is_some_and(|m| m.starts_with("video/"))
            || self
                .representations
                .iter()
                .any(|r| r.codecs.as_deref().is_some_and(|c| c.starts_with("avc")))
    }

    /// Best-fit representation for a target viewport height: the tallest
    /// rendition at or below `target_height`, or the shortest one when all
    /// renditions are taller than the target. Representations without a height
    /// are ranked by bandwidth instead.
    pub fn best_for_resolution(&self, target_height: u64) -> Option<&Representation> {
        let mut by_height: Vec<&Representation> = self
            .representations
            .iter()
            .filter(|r| r.height.is_some() && r.width.is_some())
            .collect();
        if by_height.is_empty() {
            return self
                .representations
                .iter()
                .max_by_key(|r| r.bandwidth.unwrap_or(0));
        }
        by_height.sort_by_key(|r| r.height.unwrap());
        // Highest rendition at or below the target.
        if let Some(best) = by_height
            .iter()
            .filter(|r| r.height.unwrap() <= target_height)
            .max_by_key(|r| r.height.unwrap())
        {
            return Some(best);
        }
        // All taller — pick the shortest.
        Some(by_height[0])
    }

    /// Narrow the set to a single representation by a target resolution, then
    /// resolve its segment urls through the manifest.
    pub fn pick_for_resolution(
        &self,
        manifest: &DashManifest,
        period: &Period,
        target_height: u64,
    ) -> Result<Representation, ParseError> {
        let representation = self
            .best_for_resolution(target_height)
            .ok_or_else(|| ParseError("adaptation set has no representations".to_string()))?;
        let _ = manifest.segment_urls(period, representation)?;
        Ok(representation.clone())
    }
}

impl DashManifest {
    /// Best-fit stream for a target height across the first period, returning
    /// the picked representation and its resolved segment urls. Falls back to
    /// the default target height of 720 when the caller has no preference.
    pub fn select_stream(
        &self,
        target_height: Option<u64>,
    ) -> Result<(Representation, Vec<String>), ParseError> {
        let period = self
            .periods
            .first()
            .ok_or_else(|| ParseError("manifest has no periods".to_string()))?;
        let set = period
            .adaptation_sets
            .iter()
            .find(|set| set.is_video())
            .or_else(|| period.adaptation_sets.first())
            .ok_or_else(|| ParseError("period has no adaptation sets".to_string()))?;
        let representation = set
            .best_for_resolution(target_height.unwrap_or(DEFAULT_TARGET_HEIGHT))
            .ok_or_else(|| ParseError("adaptation set has no representations".to_string()))?;
        let urls = self.segment_urls(period, representation)?;
        Ok((representation.clone(), urls))
    }

    /// Full URLs of the named segment of `representation` under `period`,
    /// resolved against the manifest base URL. Uses the representation's
    /// explicit `SegmentList` when present, otherwise the `$Number$`/`$Time$`
    /// template whichever it declares.
    pub fn segment_urls(
        &self,
        period: &Period,
        representation: &Representation,
    ) -> Result<Vec<String>, ParseError> {
        let base = self
            .base_url
            .as_deref()
            .ok_or_else(|| ParseError("manifest declares no base URL".to_string()))?;
        if let Some(list) = representation.segment_list.as_ref() {
            if list.segment_urls.is_empty() {
                return Err(ParseError(
                    "segment list declares no segment urls".to_string(),
                ));
            }
            return Ok(list
                .segment_urls
                .iter()
                .map(|media| join_segment_url(base, media))
                .collect());
        }
        let template = representation
            .segment_template
            .as_ref()
            .ok_or_else(|| ParseError("representation has no segment template".to_string()))?;
        let media = template
            .media
            .as_deref()
            .ok_or_else(|| ParseError("segment template declares no media pattern".to_string()))?;
        let count = period
            .duration_seconds
            .zip(template.duration)
            .zip(Some(template.timescale))
            .map(|((duration, seg_duration), timescale)| {
                let per_segment = seg_duration as f64 / timescale.max(1) as f64;
                if per_segment <= 0.0 {
                    0
                } else {
                    (duration / per_segment).ceil() as usize
                }
            })
            .unwrap_or(1);
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            let number = template.start_number + i as u64;
            let url = render_segment_url(base, media, number, period, representation);
            out.push(url);
        }
        Ok(out)
    }
}

/// One-call entry point: parse an MPD and pick the rendition that best fits
/// `target_height`, returning it together with the resolved segment urls.
/// Targets `DEFAULT_TARGET_HEIGHT` when the caller has no preference.
pub fn resolve_segments(
    mpd: &str,
    target_height: Option<u64>,
) -> Result<(Representation, Vec<String>), ParseError> {
    parse(mpd)?.select_stream(target_height)
}

// Substitute the `$Number$` / `$Time$` placeholders in a media pattern.
fn render_segment_url(
    base: &str,
    media: &str,
    number: u64,
    period: &Period,
    representation: &Representation,
) -> String {
    let _ = (period, representation);
    if media.contains("$Number$") {
        return join_segment_url(base, &media.replace("$Number$", &number.to_string()));
    }
    if media.contains("$Time$") {
        let template = representation.segment_template.as_ref();
        let start_number = template.map_or(1, |t| t.start_number);
        // $Time$ is the segment start expressed in timescale units.
        let time = number.saturating_sub(start_number).saturating_mul(
            template
                .and_then(|t| t.duration)
                .unwrap_or(template.map_or(1, |t| t.timescale)),
        );
        return join_segment_url(base, &media.replace("$Time$", &time.to_string()));
    }
    join_segment_url(base, media)
}

fn join_segment_url(base: &str, segment: &str) -> String {
    if segment.starts_with("http://") || segment.starts_with("https://") || segment.starts_with('/')
    {
        return segment.to_string();
    }
    format!("{}/{}", base.trim_end_matches('/'), segment)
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
        segment_template: None,
        segment_list: None,
    }
}

fn parse_segment_template_attrs(e: &quick_xml::events::BytesStart) -> SegmentTemplate {
    let attrs = attr_map(e);
    SegmentTemplate {
        media: attrs.get("media").cloned(),
        timescale: attrs
            .get("timescale")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1),
        duration: attrs.get("duration").and_then(|v| v.parse().ok()),
        start_number: attrs
            .get("startNumber")
            .and_then(|v| v.parse().ok())
            .unwrap_or(1),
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
        assert_eq!(
            manifest.base_url.as_deref(),
            Some("http://cdn.example.com/vod/")
        );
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

    #[test]
    fn resolves_segment_urls_from_number_template() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT60S">
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="100" width="320" height="180">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="seg-$Number$.m4s" />
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let period = &manifest.periods[0];
        let representation = &period.adaptation_sets[0].representations[0];
        let urls = manifest.segment_urls(period, representation).expect("urls");
        assert_eq!(urls.len(), 6);
        assert_eq!(urls[0], "http://cdn.example.com/vod/seg-1.m4s");
        assert_eq!(urls[5], "http://cdn.example.com/vod/seg-6.m4s");
    }

    #[test]
    fn resolves_segment_urls_from_time_template() {
        let mpd = r#"<MPD>
          <BaseURL>https://media.example.com/f/</BaseURL>
          <Period duration="PT120S">
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="100" width="320" height="180">
                <SegmentTemplate timescale="90000" duration="5400000" startNumber="100" media="t-$Time$.m4s" />
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let period = &manifest.periods[0];
        let representation = &period.adaptation_sets[0].representations[0];
        let urls = manifest.segment_urls(period, representation).expect("urls");
        assert_eq!(urls.len(), 2);
        assert_eq!(urls[0], "https://media.example.com/f/t-0.m4s");
        assert_eq!(urls[1], "https://media.example.com/f/t-5400000.m4s");
    }

    #[test]
    fn picks_best_resolution_for_target_height() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT60S">
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="100" width="320" height="180">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="seg-$Number$.m4s" />
              </Representation>
              <Representation id="v1" bandwidth="500" width="1280" height="720">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="seg-$Number$.m4s" />
              </Representation>
              <Representation id="v2" bandwidth="1500" width="1920" height="1080">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="seg-$Number$.m4s" />
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let period = &manifest.periods[0];
        let set = &period.adaptation_sets[0];
        let picked = set.pick_for_resolution(&manifest, period, 720).unwrap();
        assert_eq!(picked.id.as_deref(), Some("v1"));
        let picked = set.pick_for_resolution(&manifest, period, 1080).unwrap();
        assert_eq!(picked.id.as_deref(), Some("v2"));
        let picked = set.pick_for_resolution(&manifest, period, 2000).unwrap();
        assert_eq!(picked.id.as_deref(), Some("v2"));
        // target below all renditions: picks the shortest.
        let picked = set.pick_for_resolution(&manifest, period, 150).unwrap();
        assert_eq!(picked.id.as_deref(), Some("v0"));
    }

    #[test]
    fn falls_back_to_bandwidth_when_no_height() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT60S">
            <AdaptationSet contentType="video">
              <Representation id="a0" bandwidth="100" />
              <Representation id="a1" bandwidth="900" />
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let period = &manifest.periods[0];
        let set = &period.adaptation_sets[0];
        let best = set.best_for_resolution(720).expect("picked by bandwidth");
        assert_eq!(best.id.as_deref(), Some("a1"));
    }

    #[test]
    fn selects_stream_by_height_with_segment_urls() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT60S">
            <AdaptationSet contentType="audio">
              <Representation id="a0" bandwidth="64">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="a-$Number$.m4s" />
              </Representation>
            </AdaptationSet>
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="100" width="320" height="180">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="seg-$Number$.m4s" />
              </Representation>
              <Representation id="v1" bandwidth="1500" width="1920" height="1080">
                <SegmentTemplate timescale="1" duration="10" startNumber="1" media="seg-$Number$.m4s" />
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let (representation, urls) = manifest.select_stream(Some(720)).expect("select");
        assert_eq!(representation.id.as_deref(), Some("v0"));
        assert_eq!(urls.len(), 6);
        assert_eq!(urls[0], "http://cdn.example.com/vod/seg-1.m4s");
        // No preference: the 720 default still prefers the video set.
        let (representation, _) = manifest.select_stream(None).expect("select default");
        assert_eq!(representation.id.as_deref(), Some("v0"));
    }

    #[test]
    fn resolve_segments_one_call_entry_point() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/live/</BaseURL>
          <Period duration="PT10S">
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="500" width="640" height="360">
                <SegmentTemplate timescale="1" duration="2" startNumber="1" media="s-$Number$.m4s" />
              </Representation>
              <Representation id="v1" bandwidth="1800" width="1280" height="720">
                <SegmentTemplate timescale="1" duration="2" startNumber="1" media="s-$Number$.m4s" />
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        // Explicit preference: should land on the 720 representation.
        let (rep, urls) = super::resolve_segments(mpd, Some(720)).expect("one-call resolve");
        assert_eq!(rep.id.as_deref(), Some("v1"));
        assert!(!urls.is_empty());
        assert!(urls[0].contains("s-1.m4s"));
        // No preference: defaults to DEFAULT_TARGET_HEIGHT = 720.
        assert_eq!(super::DEFAULT_TARGET_HEIGHT, 720);
        let (rep_default, _) = super::resolve_segments(mpd, None).expect("default resolve");
        assert_eq!(rep_default.id.as_deref(), Some("v1"));
    }

    #[test]
    fn resolves_segments_from_an_explicit_segment_list() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT12S">
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="1400" width="1280" height="720">
                <SegmentList timescale="1" duration="4">
                  <Initialization sourceURL="init.mp4" />
                  <SegmentURL media="seg-1.m4s" />
                  <SegmentURL media="seg-2.m4s" />
                  <SegmentURL media="seg-3.m4s" />
                </SegmentList>
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let representation = &manifest.periods[0].adaptation_sets[0].representations[0];
        let list = representation
            .segment_list
            .as_ref()
            .expect("has segment list");
        assert_eq!(list.initialization.as_deref(), Some("init.mp4"));
        assert_eq!(list.segment_urls.len(), 3);
        let urls = manifest
            .segment_urls(&manifest.periods[0], representation)
            .expect("resolve");
        assert_eq!(
            urls,
            vec![
                "http://cdn.example.com/vod/seg-1.m4s",
                "http://cdn.example.com/vod/seg-2.m4s",
                "http://cdn.example.com/vod/seg-3.m4s",
            ]
        );
    }

    #[test]
    fn rejects_a_segment_list_with_no_urls() {
        let mpd = r#"<MPD>
          <BaseURL>http://cdn.example.com/vod/</BaseURL>
          <Period duration="PT4S">
            <AdaptationSet contentType="video">
              <Representation id="v0" bandwidth="500">
                <SegmentList />
              </Representation>
            </AdaptationSet>
          </Period>
        </MPD>"#;
        let manifest = parse(mpd).expect("valid mpd");
        let representation = &manifest.periods[0].adaptation_sets[0].representations[0];
        assert!(representation.segment_list.is_some());
        let err = manifest
            .segment_urls(&manifest.periods[0], representation)
            .expect_err("empty list");
        assert!(err.0.contains("no segment urls"));
    }
}
