//! Batch list parsing for multi-file download jobs.

use std::path::PathBuf;

#[derive(Debug, Clone, PartialEq)]
#[allow(dead_code, reason = "wired to the cli in a follow-up commit")]
pub struct BatchEntry {
    pub address: String,
    pub dest: Option<PathBuf>,
}

#[derive(Debug, Default)]
#[allow(dead_code, reason = "wired to the cli in a follow-up commit")]
pub struct BatchList {
    pub entries: Vec<BatchEntry>,
    pub warnings: Vec<String>,
}

/// Parses a batch list where each non-empty, non-comment line holds one
/// address, optionally followed by `> local/path` to pin the destination file.
/// Blank lines, `#` comments and CRLF endings are tolerated; malformed lines
/// are reported as warnings instead of failing the whole list.
#[allow(dead_code, reason = "wired to the cli in a follow-up commit")]
pub fn parse(source: &str) -> BatchList {
    let mut list = BatchList::default();
    for (idx, raw) in source.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (address, rest) = match line.split_once('>') {
            Some((left, right)) => (left.trim(), Some(right.trim())),
            None => (line, None),
        };
        if address.is_empty() {
            list.warnings
                .push(format!("line {}: missing address", idx + 1));
            continue;
        }
        let dest = match rest {
            Some(path) if !path.is_empty() => Some(PathBuf::from(path)),
            _ => None,
        };
        list.entries.push(BatchEntry {
            address: address.to_string(),
            dest,
        });
    }
    list
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn comment_and_blank_lines_are_skipped() {
        let list = parse("# comment\n\n  \nhttps://example.com/a.mkv\n");
        assert_eq!(list.entries.len(), 1);
        assert_eq!(list.entries[0].address, "https://example.com/a.mkv");
        assert!(list.warnings.is_empty());
    }

    #[test]
    fn plain_address_lines() {
        let list = parse("https://a/b\nhttps://c/d\n");
        let addresses: Vec<_> = list.entries.iter().map(|e| e.address.as_str()).collect();
        assert_eq!(addresses, ["https://a/b", "https://c/d"]);
    }

    #[test]
    fn addresses_with_custom_dest() {
        let list = parse("https://a/b.mp4 > movies/b.mp4\nhttps://c/d\n");
        assert_eq!(list.entries.len(), 2);
        assert_eq!(list.entries[0].address, "https://a/b.mp4");
        assert_eq!(
            list.entries[0]
                .dest
                .as_ref()
                .map(|p| p.to_string_lossy().into_owned()),
            Some("movies/b.mp4".to_string())
        );
        assert_eq!(list.entries[1].dest, None);
    }

    #[test]
    fn malformed_lines_become_warnings() {
        let list = parse("> edgy\nhttps://ok/x\n");
        assert_eq!(list.entries.len(), 1);
        assert_eq!(list.warnings.len(), 1);
        assert!(list.warnings[0].contains("missing address"));
    }

    #[test]
    fn crlf_lines_are_tolerated() {
        let list = parse("https://a/b\r\nhttps://c/d\r\n");
        assert_eq!(list.entries.len(), 2);
        assert_eq!(list.entries[1].address, "https://c/d");
    }
}
