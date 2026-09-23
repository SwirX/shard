//! Live tty rendering for `shard list`.
//!
//! When stdout is a terminal and the daemon is reachable, the list command
//! renders the download table in place and repaints it on every snapshot so
//! an operator sees progress move without running `watch`. The final frame is
//! left on the terminal, and the renderer stops as soon as no download is
//! active.

use crate::cli::render::truncate_line;
use crate::cli::style::Style;
use shard_rpc::{DownloadInfo, DownloadStatus, Request, Response, ServerEvent};
use std::io::{IsTerminal, Write};

const BAR_CELLS: usize = 15;

/// One row of the live table: id, colored status, progress bar, percent and
/// destination. Reuses the plain `Style` so glyphs and colors match the rest
/// of the CLI.
pub fn format_row(info: &DownloadInfo, style: &Style) -> String {
    let status = match info.status {
        DownloadStatus::Downloading => style.paint("38;5;39", "downloading"),
        DownloadStatus::Paused => style.paint("38;5;226", "paused"),
        DownloadStatus::Completed => style.paint("38;5;114", "completed"),
        DownloadStatus::Cancelled => style.paint("38;5;240", "cancelled"),
        DownloadStatus::Failed => style.paint("38;5;198", "failed"),
    };
    let (bar, percent) = progress_bar(info, style);
    format!(
        "{:<16} {:<12} {bar} {percent:>3}%  {}",
        info.id, status, info.dest
    )
}

fn progress_bar(info: &DownloadInfo, style: &Style) -> (String, u64) {
    let ratio = match (info.size, info.status) {
        (0, _) => 0.0,
        (size, DownloadStatus::Downloading | DownloadStatus::Paused) => {
            (info.done_bytes as f64 / size as f64).clamp(0.0, 1.0)
        }
        (_, DownloadStatus::Completed) => 1.0,
        (_, DownloadStatus::Cancelled | DownloadStatus::Failed) => 0.0,
    };
    let filled = (BAR_CELLS as f64 * ratio).round() as usize;
    let mut bar = String::new();
    for cell in 0..BAR_CELLS {
        let glyph = if cell < filled {
            style.bar_filled()
        } else {
            style.bar_empty()
        };
        bar.push_str(&style.paint("38;5;240", &glyph.to_string()));
    }
    (bar, (ratio * 100.0).round() as u64)
}

/// True while any download is still downloading or paused.
pub fn has_active(downloads: &[DownloadInfo]) -> bool {
    downloads.iter().any(|download| {
        matches!(
            download.status,
            DownloadStatus::Downloading | DownloadStatus::Paused
        )
    })
}

/// Repaint the header and one colored row per download on top of the
/// previous frame. Leaves the rendered lines in place so the shell prompt
/// continues below the final table.
pub fn paint(downloads: &[DownloadInfo], style: &Style, prev_lines: usize) -> usize {
    if !std::io::stdout().is_terminal() {
        return 0;
    }
    let mut lines = vec![format!(
        "{:<16} {:<12} {:<6} {:>3}  DEST",
        "ID", "STATUS", "PROGRESS", "%"
    )];
    for download in downloads {
        lines.push(format_row(download, style));
    }
    let terminal_width = crossterm::terminal::size()
        .map(|(columns, _)| columns as usize)
        .unwrap_or(80)
        .max(20);

    let mut out = String::new();
    if prev_lines > 0 {
        out.push_str(&format!("\x1b[{}A", prev_lines));
    }
    for line in &lines {
        out.push_str("\r\x1b[2K");
        out.push_str(&truncate_line(line, terminal_width));
        out.push('\n');
    }
    if lines.len() < prev_lines {
        for _ in lines.len()..prev_lines {
            out.push_str("\r\x1b[2K\n");
        }
        out.push_str(&format!("\x1b[{}A", prev_lines - lines.len()));
    }
    let _ = std::io::stdout().write_all(out.as_bytes());
    let _ = std::io::stdout().flush();
    lines.len()
}

/// Ask the daemon for a `List`, stream `Watch` snapshots and repaint the
/// table in place until no download is active. Returns `false` when the
/// daemon is unreachable, so long as the caller can fall back to the static
/// registry table.
pub async fn run_live_list(style: Style) -> anyhow::Result<bool> {
    let socket = crate::daemon::control_socket_path();
    let mut client = match shard_socket::Client::connect(&socket).await {
        Ok(client) => client,
        Err(_) => return Ok(false),
    };
    let downloads = match client.request(&Request::List).await? {
        Response::List { downloads } => downloads,
        other => {
            anyhow::bail!("unexpected daemon reply to list: {other:?}");
        }
    };
    if downloads.is_empty() {
        return Ok(false);
    }
    client.watch().await?;
    let mut prev_lines = 0;
    loop {
        let downloads = match client.next_event().await? {
            ServerEvent::Snapshot { downloads } => downloads,
        };
        prev_lines = paint(&downloads, &style, prev_lines);
        if !has_active(&downloads) {
            eprintln!();
            return Ok(true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(status: DownloadStatus, size: u64, done_bytes: u64, id: &str) -> DownloadInfo {
        DownloadInfo {
            id: id.into(),
            url: "http://example.invalid/f.bin".into(),
            dest: "/tmp/f.bin".into(),
            status,
            size,
            done_bytes,
            sha256: String::new(),
            error: None,
            filename: "f.bin".into(),
            path: "/tmp/f.bin".into(),
            mime: None,
            speed: 0,
            eta: None,
            segments: Vec::new(),
            segmentation_revision: 0,
        }
    }

    #[test]
    fn has_active_sees_downloading_and_paused() {
        let downloads = vec![
            info(DownloadStatus::Downloading, 100, 50, "aaa"),
            info(DownloadStatus::Completed, 100, 100, "bbb"),
        ];
        assert!(has_active(&downloads));
        let done = vec![
            info(DownloadStatus::Completed, 100, 100, "aaa"),
            info(DownloadStatus::Cancelled, 0, 0, "bbb"),
        ];
        assert!(!has_active(&done));
    }

    #[test]
    fn row_shows_percent_and_status_text() {
        let style = Style::new(false, false);
        let row = format_row(&info(DownloadStatus::Downloading, 200, 100, "abc"), &style);
        assert!(row.contains("abc"));
        assert!(row.contains("downloading"));
        assert!(row.contains("50%"));
        assert!(row.contains("/tmp/f.bin"));
    }

    #[test]
    fn completed_row_reaches_full_progress() {
        let style = Style::new(false, false);
        let row = format_row(&info(DownloadStatus::Completed, 10, 10, "abc"), &style);
        assert!(row.contains("100%"));
    }

    #[test]
    fn zero_size_rows_do_not_divide() {
        let style = Style::new(false, false);
        let row = format_row(&info(DownloadStatus::Downloading, 0, 0, "abc"), &style);
        assert!(row.contains("0%"));
    }
}
