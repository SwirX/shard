//! Absolute URL resolution for playlist-relative media locations.

use super::parser::ParseError;
use url::Url;

/// Joins a media URI against the playlist URL, yielding the absolute location
/// a client should fetch. Playlists routinely embed relative segment names -
/// often living in subdirectories and occasionally carrying their own query
/// strings - so the merge has to resolve against the playlist's own directory
/// rather than the bare host.
pub fn resolve_segment_url(playlist_url: &str, uri: &str) -> Result<String, ParseError> {
    let base = Url::parse(playlist_url)
        .map_err(|err| ParseError(format!("invalid playlist url: {err}")))?;
    base.join(uri)
        .map(|joined| joined.to_string())
        .map_err(|err| ParseError(format!("segment {uri:?} cannot be joined: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_a_relative_segment_against_the_playlist_directory() {
        let url =
            resolve_segment_url("https://cdn.example.com/vod/dir/stream.m3u8", "seg03.ts").unwrap();
        assert_eq!(url, "https://cdn.example.com/vod/dir/seg03.ts");
    }

    #[test]
    fn leaves_absolute_segments_untouched() {
        let url = resolve_segment_url(
            "https://cdn.example.com/vod/stream.m3u8",
            "https://alt.example/seg.ts",
        )
        .unwrap();
        assert_eq!(url, "https://alt.example/seg.ts");
    }

    #[test]
    fn resolves_scheme_relative_locations() {
        let url = resolve_segment_url(
            "https://cdn.example.com/vod/stream.m3u8",
            "//mirror.example/seg.ts",
        )
        .unwrap();
        assert_eq!(url, "https://mirror.example/seg.ts");
    }

    #[test]
    fn preserves_the_segment_query_string() {
        let url = resolve_segment_url(
            "https://cdn.example.com/vod/stream.m3u8",
            "seg.ts?token=abc",
        )
        .unwrap();
        assert_eq!(url, "https://cdn.example.com/vod/seg.ts?token=abc");
    }

    #[test]
    fn rejects_a_garbage_playlist_url() {
        let err = resolve_segment_url("not a url", "seg.ts").unwrap_err();
        assert!(err.0.contains("invalid playlist url"), "got: {err}");
    }
}
