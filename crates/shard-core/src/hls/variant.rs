//! Variant stream selection from a master playlist.

use super::parser::Variant;

/// Picks the rendition to download off a master playlist.
///
/// When a specific resolution is requested we honour it on an exact match;
/// otherwise the largest picture area wins (bandwidth breaks ties). A
/// missing resolution falls back to the bandwidth alone, so codec-only
/// variants never dead-end the download.
pub fn select_variant(variants: &[Variant], preferred: Option<(u64, u64)>) -> Option<&Variant> {
    if let Some(found) =
        preferred.and_then(|resolution| variants.iter().find(|v| v.resolution == Some(resolution)))
    {
        return Some(found);
    }
    variants.iter().max_by_key(|v| (area(v), v.bandwidth))
}

fn area(variant: &Variant) -> u64 {
    variant
        .resolution
        .map(|(width, height)| width.saturating_mul(height))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn variant(uri: &str, bandwidth: u64, resolution: Option<(u64, u64)>) -> Variant {
        Variant {
            uri: uri.to_string(),
            bandwidth,
            resolution,
            codecs: None,
        }
    }

    #[test]
    fn picks_the_largest_rendition_by_default() {
        let renditions = vec![
            variant("low.m3u8", 240_000, Some((854, 480))),
            variant("mid.m3u8", 1_200_000, Some((1280, 720))),
            variant("high.m3u8", 2_400_000, Some((1920, 1080))),
        ];
        let picked = select_variant(&renditions, None).unwrap();
        assert_eq!(picked.uri, "high.m3u8");
    }

    #[test]
    fn honours_an_exact_resolution_request() {
        let renditions = vec![
            variant("low.m3u8", 240_000, Some((854, 480))),
            variant("mid.m3u8", 1_200_000, Some((1280, 720))),
        ];
        let picked = select_variant(&renditions, Some((854, 480))).unwrap();
        assert_eq!(picked.uri, "low.m3u8");
    }

    #[test]
    fn falls_back_to_the_largest_when_the_request_misses() {
        let renditions = vec![
            variant("low.m3u8", 240_000, Some((854, 480))),
            variant("high.m3u8", 2_400_000, Some((1920, 1080))),
        ];
        let picked = select_variant(&renditions, Some((7680, 4320))).unwrap();
        assert_eq!(picked.uri, "high.m3u8");
    }

    #[test]
    fn resolution_less_renditions_fall_back_to_bandwidth() {
        let renditions = vec![
            variant("audio-a.m3u8", 96_000, None),
            variant("audio-b.m3u8", 128_000, None),
        ];
        let picked = select_variant(&renditions, None).unwrap();
        assert_eq!(picked.uri, "audio-b.m3u8");
    }

    #[test]
    fn returns_none_for_an_empty_master() {
        assert!(select_variant(&[], None).is_none());
    }
}
