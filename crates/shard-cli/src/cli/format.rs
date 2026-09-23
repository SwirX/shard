//! Human and json views over registry entries.
//!
//! A single row builder keeps the list/status outputs consistent: whatever
//! the table shows, the json form prints the same fields under the same
//! names, so scripts and eyes agree.

use crate::registry::Entry;
use serde::Serialize;

/// One row of the download registry, shared by the list and status commands.
#[derive(Debug, Serialize)]
pub struct RegistryRow<'a> {
    pub id: &'a str,
    pub status: String,
    pub live: String,
    pub dest: String,
}

/// Detail fields only the status command prints.
#[derive(Debug, Serialize)]
pub struct StatusView<'a> {
    pub row: RegistryRow<'a>,
    pub url: &'a str,
    pub live_text: String,
    pub pid: u32,
    pub started_at: &'a str,
    pub updated_at: &'a str,
}

/// Build the registry row for one entry, probing its control socket for the
/// live-state column.
pub fn registry_row(entry: &Entry) -> RegistryRow<'_> {
    let live = match crate::cli::control::probe(&crate::registry::socket_path(&entry.id)) {
        Some(reply) => match reply.as_str() {
            "cancelled" | "ok" => "off".to_string(),
            other => other.to_string(),
        },
        None => "-".to_string(),
    };
    let dest = entry
        .final_dest
        .as_ref()
        .unwrap_or(&entry.dest)
        .display()
        .to_string();
    RegistryRow {
        id: &entry.id,
        status: entry.status.to_string(),
        live,
        dest,
    }
}

/// Build the status view for one entry, probing the socket for the running
/// state and the daemon's reply.
pub fn status_view(entry: &Entry) -> StatusView<'_> {
    let probe = crate::cli::control::probe(&crate::registry::socket_path(&entry.id));
    let live_text = match probe.as_deref() {
        Some(reply) => format!("running ({reply})"),
        None => "not running".to_string(),
    };
    StatusView {
        row: registry_row(entry),
        url: &entry.url,
        live_text,
        pid: entry.pid,
        started_at: &entry.started_at,
        updated_at: &entry.updated_at,
    }
}

/// One row built from the daemon's live snapshot instead of the registry.
#[derive(Debug, Serialize)]
pub struct LiveRow {
    pub id: String,
    pub status: String,
    pub live: String,
    pub dest: String,
}

/// Build a row for a live daemon download: the status is authoritative and
/// the live column carries progress plus transfer rate.
pub fn live_row(info: &shard_rpc::DownloadInfo) -> LiveRow {
    let percent = (info.size > 0).then(|| {
        format!(
            "{:.0}%",
            info.done_bytes.min(info.size) as f64 / info.size as f64 * 100.0
        )
    });
    let live = match info.status {
        shard_rpc::DownloadStatus::Downloading => match (percent, info.speed) {
            (Some(percent), speed) if speed > 0 => format!("{percent} {}/s", human_bytes(speed)),
            (Some(percent), _) => percent,
            (None, _) => "…".to_string(),
        },
        shard_rpc::DownloadStatus::Paused => "paused".to_string(),
        shard_rpc::DownloadStatus::Completed => "done".to_string(),
        _ => "-".to_string(),
    };
    LiveRow {
        id: info.id.clone(),
        status: format!("{:?}", info.status).to_lowercase(),
        live,
        dest: if info.dest.is_empty() {
            info.url.clone()
        } else {
            info.dest.clone()
        },
    }
}

/// Compact binary byte count used by the live column.
fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut value = bytes as f64;
    let mut unit = 0;
    while value >= 1024.0 && unit + 1 < UNITS.len() {
        value /= 1024.0;
        unit += 1;
    }
    if unit == 0 {
        format!("{bytes} B")
    } else {
        format!("{value:.1} {}", UNITS[unit])
    }
}

/// Print a serializable value as pretty json on stdout.
pub fn print_json(row: &impl Serialize) -> anyhow::Result<()> {
    println!("{}", serde_json::to_string_pretty(row)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry() -> Entry {
        crate::registry::Entry {
            id: "abc".into(),
            url: "http://example.invalid/file.bin".into(),
            dest: "unused".into(),
            final_dest: Some("/tmp/out.bin".into()),
            pid: 42,
            status: crate::registry::EntryStatus::Completed,
            started_at: "2026-09-15T09:00:00Z".into(),
            updated_at: "2026-09-15T09:01:00Z".into(),
            size: 0,
            downloaded: 0,
            sha256: None,
            error: None,
        }
    }

    #[test]
    fn registry_row_uses_final_destination() {
        let entry = entry();
        let row = registry_row(&entry);
        assert_eq!(row.dest, "/tmp/out.bin");
        assert_eq!(row.id, "abc");
        assert_eq!(row.status, "completed");
    }

    #[test]
    fn status_view_carries_daemon_free_fields() {
        let entry = entry();
        let view = status_view(&entry);
        assert_eq!(view.pid, 42);
        assert_eq!(view.url, "http://example.invalid/file.bin");
        assert_eq!(view.row.status, "completed");
    }

    #[test]
    fn live_row_reports_daemon_status_and_progress() {
        let mut info = shard_rpc::DownloadInfo {
            id: "abc".into(),
            url: "http://example.invalid/file.bin".into(),
            dest: "/tmp/out.bin".into(),
            status: shard_rpc::DownloadStatus::Downloading,
            size: 1000,
            done_bytes: 250,
            sha256: String::new(),
            error: None,
            filename: "file.bin".into(),
            path: String::new(),
            mime: None,
            speed: 2048,
            eta: Some(1),
            segments: Vec::new(),
            segmentation_revision: 0,
        };
        let row = live_row(&info);
        assert_eq!(row.status, "downloading");
        assert_eq!(row.live, "25% 2.0 KiB/s");

        info.status = shard_rpc::DownloadStatus::Paused;
        let paused = live_row(&info);
        assert_eq!(paused.status, "paused");
        assert_eq!(paused.live, "paused");
    }

    #[test]
    fn status_view_serializes_flat_field_names() {
        let entry = entry();
        let json = serde_json::to_string(&status_view(&entry)).unwrap();
        assert!(json.contains("\"id\":\"abc\""));
    }
}
