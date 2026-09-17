//! Desktop notifications for finished downloads.
//!
//! Notifications are best-effort: a missing `notify-send` or a headless
//! display are common in scripting environments, so every failure is treated
//! as "no notification" rather than an error the caller must handle.

use std::process::Command;

use shard_core::engine::{DownloadOutcome, OutcomeStatus};

/// Post a completion notification for a finished download.
pub fn download_finished(outcome: &DownloadOutcome) {
    let (urgency, body) = match outcome.status {
        OutcomeStatus::Completed => (
            "normal",
            if outcome.size > 0 {
                let hash = if outcome.sha256.is_empty() {
                    String::new()
                } else {
                    format!(" (sha256 {})", short_hash(&outcome.sha256))
                };
                format!("{} downloaded ({} bytes{hash}).", outcome.dest_path.display(), outcome.size)
            } else {
                format!("{} downloaded.", outcome.dest_path.display())
            },
        ),
        OutcomeStatus::Cancelled => ("low", format!("{} cancelled.", outcome.dest_path.display())),
    };

    send("shard", &body, urgency);
}

pub fn download_failed(url: &str, reason: &str) {
    let body = format!("{url} failed: {reason}");
    send("shard", &body, "critical");
}

fn short_hash(hash: &str) -> &str {
    hash.get(..12).unwrap_or(hash)
}

fn send(summary: &str, body: &str, urgency: &str) {
    let _ = Command::new("notify-send")
        .args(["-a", "shard", "-u", urgency, summary, body])
        .status();
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    fn outcome(size: u64, hash: &str, status: OutcomeStatus) -> DownloadOutcome {
        DownloadOutcome {
            final_url: "https://example.com/file.bin".to_string(),
            size,
            sha256: hash.to_string(),
            dest_path: PathBuf::from("/tmp/file.bin"),
            status,
        }
    }

    #[test]
    fn hash_is_shortened_to_twelve_chars() {
        assert_eq!(
            short_hash("abcdef0123456789"),
            "abcdef012345"
        );
    }

    #[test]
    fn short_hash_keeps_short_values() {
        assert_eq!(short_hash("abc"), "abc");
    }
}