//! Disk-space preflight checks run before a transfer begins.

use crate::engine::error::{DownloadError, DownloadResult};
use std::path::Path;

/// Minimum free bytes the destination filesystem must report before a
/// download may start. Kept deliberately small; real headroom is compared
/// against the remote's content length when known.
pub const MIN_HEADROOM_BYTES: u64 = 64 * 1024 * 1024;

/// Free bytes on the filesystem backing `path`. The file need not exist yet:
/// only its parent directory is resolved, so an about-to-be-created download
/// target reports the real device it will land on.
pub fn free_bytes(path: &Path) -> std::io::Result<u64> {
    let probe = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let resolved = std::fs::canonicalize(probe).unwrap_or_else(|_| probe.to_path_buf());
    let stat = unsafe {
        let mut st: libc::statvfs = std::mem::zeroed();
        let c_path = std::ffi::CString::new(resolved.as_os_str().as_encoded_bytes())
            .map_err(|_| std::io::Error::other("path contains a NUL byte"))?;
        if libc::statvfs(c_path.as_ptr(), &mut st) != 0 {
            return Err(std::io::Error::last_os_error());
        }
        st
    };
    Ok(stat.f_bsize.saturating_mul(stat.f_bavail))
}

/// True when the filesystem behind `path` currently reports at least
/// `MIN_HEADROOM_BYTES` free.
pub fn has_headroom(path: &Path) -> bool {
    free_bytes(path).is_ok_and(|free| free >= MIN_HEADROOM_BYTES)
}

/// Convert a free-byte count into a `DownloadError::InsufficientDiskSpace`
/// or `None` when the preflight passed.
pub fn check_headroom(path: &Path) -> DownloadResult<()> {
    match free_bytes(path) {
        Ok(free) => grade_headroom(free),
        Err(err) => Err(DownloadError::InsufficientDiskSpace {
            reason: format!("the target filesystem is unavailable: {err}"),
        }),
    }
}

/// Prove that `path` exists (or can be created) and accepts writes, so a
/// caller only acknowledges a download that can actually land. Creates and
/// removes a small probe file; leaves nothing behind on success.
pub fn check_writable(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)?;
    let probe = path.join(format!(".shard-write-probe-{}", std::process::id()));
    std::fs::File::create(&probe)?;
    std::fs::remove_file(&probe)
}

/// Preflight decision for a free-byte reading. Split out so the insufficient
/// branch is unit-testable without filling a real filesystem.
fn grade_headroom(free: u64) -> DownloadResult<()> {
    if free >= MIN_HEADROOM_BYTES {
        Ok(())
    } else {
        Err(DownloadError::InsufficientDiskSpace {
            reason: "the target filesystem reports less than the minimum headroom".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tmpdir_has_headroom() {
        let dir = std::env::temp_dir();
        assert!(has_headroom(&dir), "temp filesystem should be non-empty");
    }

    #[test]
    fn free_bytes_on_a_missing_path_still_reports_the_parent_volume() {
        // canonicalize falls back to the raw path; statvfs still answers for
        // the containing filesystem because the path is name-resolved by vfs.
        let ghost = std::env::temp_dir().join("shard-no-such-headroom-file.bin");
        assert!(free_bytes(&ghost).is_ok());
    }

    #[test]
    fn min_headroom_is_requested() {
        let dir = std::env::temp_dir();
        let before = free_bytes(&dir).unwrap();
        assert!(before >= MIN_HEADROOM_BYTES);
    }

    #[test]
    fn grade_accepts_at_least_min_headroom() {
        assert!(grade_headroom(MIN_HEADROOM_BYTES).is_ok());
    }

    #[test]
    fn grade_refuses_a_critically_low_filesystem() {
        let err = grade_headroom(MIN_HEADROOM_BYTES - 1).unwrap_err();
        matches!(err, DownloadError::InsufficientDiskSpace { .. });
    }

    #[test]
    fn writable_destination_passes_and_creates_missing_dirs() {
        let dir = std::env::temp_dir().join(format!("shard-writable-{}", std::process::id()));
        let nested = dir.join("a").join("b");
        check_writable(&nested).expect("a creatable destination is writable");
        assert!(nested.is_dir());
        assert_eq!(
            std::fs::read_dir(&nested).unwrap().count(),
            0,
            "the probe file is removed"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn read_only_destination_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("shard-readonly-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        let result = check_writable(&dir);
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(result.is_err(), "a read-only destination must be refused");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
