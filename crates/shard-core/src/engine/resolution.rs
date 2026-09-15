/// Height-based representation picker shared by the dash and future HLS lanes.
///
/// The picker operates on a small, typed view of each rendition — just enough
/// to make a selection decision without pulling in the full parser graph.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    pub id: String,
    pub height: u64,
    pub bandwidth: u64,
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
}
