use crate::engine::error::{DownloadError, DownloadResult};
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use tokio::task::spawn_blocking;

pub struct PositionalWriter {
    file: Arc<File>,
}

impl PositionalWriter {
    pub fn open(path: &Path) -> DownloadResult<Self> {
        // An explicit output path may point into directories that do not
        // exist yet; creating them matches what a user expects from -o.
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)?;
        }
        let file = File::create(path)?;
        Ok(Self {
            file: Arc::new(file),
        })
    }

    pub fn open_existing(path: &Path) -> DownloadResult<Self> {
        let file = std::fs::OpenOptions::new().write(true).open(path)?;
        Ok(Self {
            file: Arc::new(file),
        })
    }

    pub fn preallocate(&self, size: u64) -> DownloadResult<()> {
        self.file.set_len(size)?;
        Ok(())
    }

    pub async fn write_at(&self, buffer: Vec<u8>, offset: u64) -> DownloadResult<()> {
        let file = Arc::clone(&self.file);
        spawn_blocking(move || file.write_at(&buffer, offset))
            .await
            .map_err(|join_err| DownloadError::Io(std::io::Error::other(join_err.to_string())))?
            .map_err(DownloadError::Io)?;
        Ok(())
    }

    pub fn sync_all(&self) -> DownloadResult<()> {
        self.file.sync_all()?;
        Ok(())
    }

    pub fn current_len(&self) -> DownloadResult<u64> {
        Ok(self.file.metadata()?.len())
    }
}

pub fn file_len(path: &Path) -> DownloadResult<u64> {
    std::fs::metadata(path)
        .map(|meta| meta.len())
        .map_err(DownloadError::Io)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    fn scratch_path() -> std::path::PathBuf {
        let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!("shard-writer-test-{id}"))
    }

    #[tokio::test]
    async fn positional_writes_land_at_their_offsets() {
        let path = scratch_path();
        let writer = PositionalWriter::open(&path).unwrap();
        writer.preallocate(16).unwrap();

        writer.write_at(vec![1, 2, 3], 0).await.unwrap();
        writer.write_at(vec![7, 8, 9], 8).await.unwrap();

        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes, vec![1, 2, 3, 0, 0, 0, 0, 0, 7, 8, 9, 0, 0, 0, 0, 0]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn preallocation_sets_expected_length() {
        let path = scratch_path();
        let writer = PositionalWriter::open(&path).unwrap();
        writer.preallocate(4 * 1024 * 1024).unwrap();
        assert_eq!(writer.current_len().unwrap(), 4 * 1024 * 1024);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn open_creates_missing_parent_directories() {
        let dir = std::env::temp_dir().join(format!("shard-writer-parents-{}", std::process::id()));
        let nested = dir.join("a").join("b").join("out.bin");
        let writer = PositionalWriter::open(&nested).expect("open creates parents");
        writer.preallocate(4).unwrap();
        assert!(nested.is_file());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
