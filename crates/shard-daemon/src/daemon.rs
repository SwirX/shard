use crate::Backend;
use shard_rpc::DownloadInfo;
use shard_socket::{Handler, UnixListener, serve};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio::sync::watch;

/// Name of the control socket inside the daemon's run directory
/// (e.g. `~/.local/share/shard/run/control.sock`).
pub const SOCKET_NAME: &str = "control.sock";

/// The daemon: binds the control socket, serves the protocol and owns the
/// process lifecycle. State (manager, registry, history) lives behind the
/// [`Backend`] supplied by the host process.
pub struct Daemon {
    socket_path: PathBuf,
}

impl Daemon {
    /// Prepare the daemon bound to `run_dir` (the directory that holds the
    /// control socket and per-download sockets).
    pub fn new(run_dir: &Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(run_dir)?;
        // The control socket grants full download control: keep the run
        // directory private to the user that owns the daemon.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(run_dir, std::fs::Permissions::from_mode(0o700))?;
        }
        Ok(Self {
            socket_path: run_dir.join(SOCKET_NAME),
        })
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Serve until `shutdown` fires or the process receives SIGINT/SIGTERM.
    pub async fn run<B: Backend>(
        self,
        backend: Arc<B>,
        mut shutdown: watch::Receiver<bool>,
    ) -> std::io::Result<()> {
        // One daemon per run dir: a second process must leave the live socket
        // alone instead of unlinking and rebinding it (which would strand the
        // first daemon and let it delete the second one's socket on exit).
        let _run_lock = match acquire_run_lock(self.socket_path.parent().unwrap_or(Path::new(".")))?
        {
            Some(lock) => lock,
            None => {
                eprintln!("shard daemon: another daemon is already running");
                return Ok(());
            }
        };
        let _ = std::fs::remove_file(&self.socket_path);
        let listener = UnixListener::bind(&self.socket_path)?;
        // Only the owning user may talk to the daemon.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&self.socket_path, std::fs::Permissions::from_mode(0o600))?;
        }
        eprintln!("shard daemon: listening on {}", self.socket_path.display());

        let handler = Arc::new(HandlerBridge { backend });
        let serve_task = tokio::spawn(serve(listener, handler));

        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() {
                    eprintln!("shard daemon: shutdown channel closed");
                }
            }
            _ = tokio::signal::ctrl_c() => {}
        }

        serve_task.abort();
        let _ = std::fs::remove_file(&self.socket_path);
        eprintln!("shard daemon: goodbye");
        Ok(())
    }
}

/// Take the run-dir lock that guarantees a single daemon: `None` means another
/// live daemon already owns the socket. The lock is released when the returned
/// file is dropped or the process exits.
fn acquire_run_lock(run_dir: &Path) -> std::io::Result<Option<std::fs::File>> {
    let path = run_dir.join("daemon.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(std::fs::TryLockError::WouldBlock) => Ok(None),
        Err(std::fs::TryLockError::Error(err)) => Err(err),
    }
}

struct HandlerBridge<B> {
    backend: Arc<B>,
}

#[async_trait::async_trait]
impl<B: Backend> Handler for HandlerBridge<B> {
    async fn handle(&self, request: shard_rpc::Request) -> Option<shard_rpc::Response> {
        Some(self.backend.handle(request).await)
    }

    async fn snapshot(&self) -> Vec<DownloadInfo> {
        self.backend.snapshot().await
    }

    async fn watch(&self) -> Option<broadcast::Receiver<Vec<DownloadInfo>>> {
        Some(self.backend.watch().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_lock_is_exclusive_and_reusable() {
        let dir = std::env::temp_dir().join(format!("shard-daemon-lock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let first = acquire_run_lock(&dir).unwrap().expect("first lock");
        assert!(
            acquire_run_lock(&dir).unwrap().is_none(),
            "a second daemon must be refused while the first holds the lock"
        );
        drop(first);
        assert!(
            acquire_run_lock(&dir).unwrap().is_some(),
            "the lock is reusable once the daemon exits"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
