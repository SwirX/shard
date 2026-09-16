//! Height-based representation picker shared by the dash and future HLS lanes,
//! plus a short-lived URL resolution cache for the daemon.
//!
//! The picker operates on a small, typed view of each rendition — just enough
//! to make a selection decision without pulling in the full parser graph.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub id: String,
    pub height: u64,
    pub bandwidth: u64,
}

/// Result of resolving a URL to its final destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedUrl {
    pub final_url: String,
    pub content_length: u64,
}

/// Time-to-live for a cached URL resolution.
pub const RESOLUTION_TTL: Duration = Duration::from_secs(300);

/// A thread-safe URL-resolution cache that expires entries after a TTL.
///
/// The expensive network lookup happens in the caller; this type owns only
/// the bookkeeping so it has no I/O and is trivially testable.
pub struct UrlCache {
    entries: Mutex<HashMap<String, CacheEntry>>,
    ttl: Duration,
}

struct CacheEntry {
    resolved: ResolvedUrl,
    inserted_at: Instant,
}

impl UrlCache {
    pub fn new(ttl: Duration) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    pub fn with_default_ttl() -> Self {
        Self::new(RESOLUTION_TTL)
    }

    /// Return the cached resolution for `url` when it is fresh; a stale entry
    /// is dropped on read and reported as a miss.
    pub fn get(&self, url: &str) -> Option<ResolvedUrl> {
        let mut entries = self.entries.lock().expect("url cache poisoned");
        let entry = entries.get(url)?;
        if entry.inserted_at.elapsed() > self.ttl {
            entries.remove(url);
            return None;
        }
        Some(entry.resolved.clone())
    }

    /// Store a resolution under `url`, replacing any prior entry.
    pub fn insert(&self, url: String, resolved: ResolvedUrl) {
        let mut entries = self.entries.lock().expect("url cache poisoned");
        entries.insert(
            url,
            CacheEntry {
                resolved,
                inserted_at: Instant::now(),
            },
        );
    }

    /// Number of entries currently held (used by tests and status).
    pub fn len(&self) -> usize {
        self.entries.lock().expect("url cache poisoned").len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Pick the best rendition for `target_height`: the tallest rendition at or
/// below the target, or the shortest rendition when all candidates are taller.
/// Representations with no height use bandwidth as a fallback ranking.
pub fn pick_by_height(candidates: &[Candidate], target_height: u64) -> Option<&Candidate> {
    if candidates.is_empty() {
        return None;
    }
    let mut by_height: Vec<&Candidate> = candidates
        .iter()
        .filter(|c| c.height > 0)
        .collect();
    if by_height.is_empty() {
        return candidates.iter().max_by_key(|c| c.bandwidth);
    }
    by_height.sort_by_key(|c| c.height);
    // Tallest at or below the target.
    if let Some(best) = by_height
        .iter()
        .filter(|c| c.height <= target_height)
        .max_by_key(|c| c.height)
    {
        return Some(best);
    }
    // All taller — return the shortest.
    Some(by_height[0])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn picks_tallest_within_cap() {
        let c = candidates(&[
            ("v0", 180, 100),
            ("v1", 720, 500),
            ("v2", 1080, 1500),
        ]);
        assert_eq!(pick_by_height(&c, 720).unwrap().id, "v1");
        assert_eq!(pick_by_height(&c, 1080).unwrap().id, "v2");
    }

    #[test]
    fn target_below_all_returns_shortest() {
        let c = candidates(&[
            ("v0", 180, 100),
            ("v1", 720, 500),
            ("v2", 1080, 1500),
        ]);
        assert_eq!(pick_by_height(&c, 150).unwrap().id, "v0");
    }

    #[test]
    fn heightless_candidates_ranked_by_bandwidth() {
        let c = candidates(&[
            ("a0", 0, 100),
            ("a1", 0, 900),
        ]);
        assert_eq!(pick_by_height(&c, 720).unwrap().id, "a1");
    }

    #[test]
    fn empty_list_returns_none() {
        let c: Vec<Candidate> = Vec::new();
        assert!(pick_by_height(&c, 720).is_none());
    }

    fn candidates(raw: &[(&str, u64, u64)]) -> Vec<Candidate> {
        raw.iter()
            .map(|(id, height, bw)| Candidate {
                id: id.to_string(),
                height: *height,
                bandwidth: *bw,
            })
            .collect()
    }

    #[test]
    fn cache_hit_returns_stored_resolution() {
        let cache = UrlCache::with_default_ttl();
        let resolved = ResolvedUrl {
            final_url: "https://cdn.example.com/final.bin".into(),
            content_length: 42,
        };
        cache.insert("https://s.example/x".into(), resolved.clone());
        assert_eq!(cache.len(), 1);
        assert_eq!(cache.get("https://s.example/x"), Some(resolved));
    }

    #[test]
    fn cache_miss_returns_none() {
        let cache = UrlCache::with_default_ttl();
        assert_eq!(cache.get("https://nothing.example"), None);
        assert!(cache.is_empty());
    }

    #[test]
    fn stale_entry_is_dropped_and_reported_as_miss() {
        let cache = UrlCache::new(Duration::from_millis(30));
        cache.insert(
            "https://s.example/x".into(),
            ResolvedUrl {
                final_url: "https://cdn.example.com/final.bin".into(),
                content_length: 42,
            },
        );
        assert!(cache.get("https://s.example/x").is_some());
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(cache.get("https://s.example/x"), None);
        assert!(cache.is_empty());
    }

    #[test]
    fn reinsert_refreshes_the_ttl() {
        let cache = UrlCache::new(Duration::from_millis(80));
        let make = |len| ResolvedUrl {
            final_url: format!("https://cdn.example.com/{len}.bin"),
            content_length: len,
        };
        cache.insert("https://s.example/x".into(), make(1));
        std::thread::sleep(Duration::from_millis(40));
        cache.insert("https://s.example/x".into(), make(2));
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(cache.get("https://s.example/x"), Some(make(2)));
    }
}
