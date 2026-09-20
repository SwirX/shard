use crate::config::Config;
use crate::history::{History, HistoryEntry};
use crate::registry::{Entry, EntryStatus, Registry, data_dir, iso_now, new_id};
use shard_core::engine::http::BasicAuth;
use shard_core::engine::metadata::RemoteResolver;
use shard_core::engine::resolution::{ResolvedUrl, UrlCache};
use shard_core::engine::{
    Controller, DownloadManager, DownloadOptions, FiletypeRouting, OutcomeStatus, ProgressEvent,
    RateLimiter,
};
use shard_daemon::{Backend, Daemon};
use shard_rpc::{DownloadInfo, DownloadStatus, Request, Response};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, broadcast, mpsc, watch};

/// Result of asking the daemon to take over a download.
pub enum Attach {
    /// Handed off to the running daemon, which owns it from now on.
    Started(String),
    /// No daemon is listening on the control socket.
    Unreachable,
}

/// Ask the daemon to start `url`; the caller decides what to do when no
/// daemon is running. Explicit `dest`/`connections` are forwarded, everything
/// else comes from the daemon's own config.
pub async fn attach_download(
    url: &str,
    dest: Option<&str>,
    connections: Option<u32>,
    rate: Option<u64>,
) -> anyhow::Result<Attach> {
    let socket = control_socket_path();
    let mut client = match shard_socket::Client::connect(&socket).await {
        Ok(client) => client,
        Err(_) => return Ok(Attach::Unreachable),
    };
    match client
        .request(&Request::Start {
            url: url.to_string(),
            dest: dest.map(|value| value.to_string()),
            connections,
            rate_limit: rate,
        })
        .await?
    {
        Response::Started { id } => Ok(Attach::Started(id)),
        Response::Error { code, message } => Err(anyhow::anyhow!(
            "daemon refused to start ({code}): {message}"
        )),
        other => Err(anyhow::anyhow!("unexpected daemon reply: {other:?}")),
    }
}

/// Location of the daemon's control socket (run dir + socket name).
pub fn control_socket_path() -> PathBuf {
    data_dir().join("run").join(shard_daemon::SOCKET_NAME)
}

/// Run the `shard daemon` subcommand: own the download engine, the registry,
/// history and the control socket until interrupted.
pub async fn run() -> anyhow::Result<()> {
    let conf = Config::load()?;
    let manager = DownloadManager::new()?;
    let backend = Arc::new(DaemonBackend::new(manager, conf)?);
    let (_shutdown, shutdown_rx) = watch::channel(false);
    let run_dir = data_dir().join("run");
    let daemon = Daemon::new(&run_dir)?;
    daemon.run(backend, shutdown_rx).await?;
    Ok(())
}

/// Shared, but-avoiding-&self-borrow state handed to background tasks.
#[derive(Clone)]
struct DaemonState {
    registry: Arc<Mutex<Registry>>,
    history: Arc<Mutex<History>>,
    controllers: Arc<Mutex<HashMap<String, Controller>>>,
    live_bytes: Arc<Mutex<HashMap<String, (u64, u64)>>>,
    global_limit: Option<RateLimiter>,
    bus: broadcast::Sender<Vec<DownloadInfo>>,
}

struct DaemonBackend {
    manager: DownloadManager,
    conf: Config,
    state: DaemonState,
    resolver: RemoteResolver,
    url_cache: UrlCache,
}

fn daemon_auth(conf: &Config) -> Option<BasicAuth> {
    let user = conf.download.auth_user.trim();
    if user.is_empty() {
        return None;
    }
    Some(BasicAuth {
        username: user.to_string(),
        password: conf.download.auth_password.clone(),
    })
}

fn non_empty_daemon(s: &str) -> Option<String> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

impl DaemonBackend {
    fn new(manager: DownloadManager, conf: Config) -> anyhow::Result<Self> {
        Self::assemble(manager, conf, UrlCache::with_default_ttl())
    }

    fn assemble(
        manager: DownloadManager,
        conf: Config,
        url_cache: UrlCache,
    ) -> anyhow::Result<Self> {
        let history = History::open()?;
        let (bus, _) = broadcast::channel(128);
        let global_limit = (conf.download.global_rate_limit > 0)
            .then(|| RateLimiter::new(conf.download.global_rate_limit));
        let mut registry = Registry::load();
        registry.reconcile_orphans();
        Ok(Self {
            manager,
            conf,
            state: DaemonState {
                registry: Arc::new(Mutex::new(registry)),
                history: Arc::new(Mutex::new(history)),
                controllers: Arc::new(Mutex::new(HashMap::new())),
                live_bytes: Arc::new(Mutex::new(HashMap::new())),
                global_limit,
                bus,
            },
            resolver: RemoteResolver::new()?,
            url_cache,
        })
    }

    /// Resolve a URL to its final destination, reloading the entry from the
    /// remote when the five-minute cache has gone stale.
    async fn resolve_url(&self, url: &str) -> Response {
        if let Some(hit) = self.url_cache.get(url) {
            return Response::Resolved {
                original: url.to_string(),
                resolved_url: hit.final_url,
                content_length: hit.content_length,
            };
        }
        match self.resolver.resolve(url).await {
            Ok(metadata) => {
                self.url_cache.insert(
                    url.to_string(),
                    ResolvedUrl {
                        final_url: metadata.final_url.clone(),
                        content_length: metadata.size.unwrap_or(0),
                    },
                );
                Response::Resolved {
                    original: url.to_string(),
                    resolved_url: metadata.final_url,
                    content_length: metadata.size.unwrap_or(0),
                }
            }
            Err(err) => Response::Error {
                code: "resolve_failed".into(),
                message: err.to_string(),
            },
        }
    }

    async fn start_download(
        &self,
        url: &str,
        dest: Option<String>,
        rate_limit: Option<u64>,
    ) -> Response {
        let id = new_id();
        let (dest_path, routing) = self.resolve_dest(dest);
        let options = DownloadOptions {
            url: url.to_string(),
            dest_path: dest_path.clone(),
            chunk_size: self.conf.download.chunk_size,
            connections: self.conf.download.connections,
            max_attempts: self.conf.download.max_attempts,
            retry_base_delay: Duration::from_millis(self.conf.download.retry_base_ms),
            retry_max_delay: Duration::from_millis(self.conf.download.retry_max_ms),
            checkpoint_interval: Duration::from_millis(self.conf.download.checkpoint_ms),
            resume: self.conf.download.resume,
            routing,
            rate_limit_bytes_per_sec: rate_limit.unwrap_or(self.conf.download.rate_limit),
            global_limiter: self.state.global_limit.clone(),
            auth: daemon_auth(&self.conf),
            cookies: Vec::new(),
            proxy: non_empty_daemon(&self.conf.download.proxy),
            mirrors: self.conf.download.mirrors.clone(),
        };
        let (progress_tx, mut progress_rx) = mpsc::channel(1024);
        let handle = match self.manager.start(&options, Some(progress_tx)) {
            Ok(handle) => handle,
            Err(err) => {
                return Response::Error {
                    code: "start_failed".into(),
                    message: err.to_string(),
                };
            }
        };
        let controller = handle.controller.clone();
        self.state
            .controllers
            .lock()
            .await
            .insert(id.clone(), controller);

        let entry = Entry {
            id: id.clone(),
            url: url.to_string(),
            dest: dest_path.clone(),
            final_dest: None,
            status: EntryStatus::Downloading,
            pid: std::process::id(),
            started_at: iso_now(),
            updated_at: iso_now(),
        };
        let mut registry = self.state.registry.lock().await;
        let _ = registry.add(&entry);
        drop(registry);

        let state = self.state.clone();
        let forwarder_id = id.clone();
        let forwarder = state.clone();
        tokio::spawn(async move {
            let mut chunk_written: HashMap<usize, u64> = HashMap::new();
            let mut total = 0u64;
            let mut last_emit = Instant::now() - Duration::from_millis(250);
            while let Some(event) = progress_rx.recv().await {
                match event {
                    ProgressEvent::Start { total: t, .. } => total = t,
                    ProgressEvent::ChunkAdvanced { index, written, .. } => {
                        chunk_written.insert(index, written);
                    }
                    _ => {}
                }
                if last_emit.elapsed() >= Duration::from_millis(250) {
                    let done: u64 = chunk_written.values().sum();
                    emit_snapshot(&forwarder, &forwarder_id, total, done, false).await;
                    last_emit = Instant::now();
                }
            }
            let done: u64 = chunk_written.values().sum();
            emit_snapshot(&forwarder, &forwarder_id, total, done, false).await;
        });
        let completion_state = state.clone();
        tokio::spawn(async move {
            let mut handle = handle;
            let outcome = handle.wait().await;
            complete_download(&completion_state, &entry, outcome).await;
        });

        emit_snapshot(&self.state, &id, 0, 0, false).await;

        Response::Started { id }
    }

    fn resolve_dest(&self, dest: Option<String>) -> (PathBuf, Option<FiletypeRouting>) {
        match dest {
            Some(dest) => (expand_tilde(&dest), None),
            None => {
                let base = expand_tilde(&self.conf.download.download_dir);
                (
                    base.clone(),
                    Some(FiletypeRouting {
                        dirs: [
                            ("video", self.conf.filetype.video.as_str()),
                            ("image", self.conf.filetype.image.as_str()),
                            ("audio", self.conf.filetype.audio.as_str()),
                            ("archive", self.conf.filetype.archive.as_str()),
                            ("document", self.conf.filetype.document.as_str()),
                            ("other", self.conf.filetype.other.as_str()),
                        ]
                        .into_iter()
                        .map(|(category, leaf)| (category.to_string(), leaf.to_string()))
                        .collect(),
                        other: self.conf.filetype.other.clone(),
                    }),
                )
            }
        }
    }

    async fn list(&self) -> Response {
        Response::List {
            downloads: self.current_snapshot().await,
        }
    }

    async fn status(&self, needle: &str) -> Response {
        let controllers = self.state.controllers.lock().await;
        let live = self.state.live_bytes.lock().await;
        let registry = self.state.registry.lock().await;
        match registry.by_id_or_url(needle) {
            Some(entry) => Response::Status {
                download: Some(to_info(entry, &controllers, live.get(&entry.id).copied())),
            },
            None => Response::Status { download: None },
        }
    }

    async fn control(&self, id: &str, action: impl Fn(&Controller)) -> Response {
        let response = {
            let controllers = self.state.controllers.lock().await;
            match controllers.get(id) {
                Some(controller) => {
                    action(controller);
                    Response::Ack { id: id.to_string() }
                }
                None => Response::Error {
                    code: "not_running".into(),
                    message: format!("download {id} is not running in this daemon"),
                },
            }
        };
        // Pausing or resuming changes the visible status without producing
        // progress events, so push a snapshot or watchers never see it.
        if matches!(response, Response::Ack { .. }) {
            broadcast_snapshot(&self.state).await;
        }
        response
    }

    async fn current_snapshot(&self) -> Vec<DownloadInfo> {
        let controllers = self.state.controllers.lock().await;
        let live = self.state.live_bytes.lock().await;
        let registry = self.state.registry.lock().await;
        snapshot_info(&registry.entries, &controllers, &live)
    }
}

#[async_trait::async_trait]
impl Backend for DaemonBackend {
    async fn handle(&self, request: Request) -> Response {
        match request {
            Request::Ping => Response::Pong,
            Request::Start {
                url,
                dest,
                rate_limit,
                ..
            } => self.start_download(&url, dest, rate_limit).await,
            Request::List => self.list().await,
            Request::Status { id } => self.status(&id).await,
            Request::Pause { id } => self.control(&id, Controller::pause).await,
            Request::Resume { id } => self.control(&id, Controller::resume).await,
            Request::Cancel { id } => self.control(&id, Controller::cancel).await,
            Request::Resolve { url } => self.resolve_url(&url).await,
            Request::Watch => Response::Error {
                code: "watch_via_socket".into(),
                message: "the transport streams Watch snapshots itself".into(),
            },
        }
    }

    async fn snapshot(&self) -> Vec<DownloadInfo> {
        self.current_snapshot().await
    }

    async fn watch(&self) -> broadcast::Receiver<Vec<DownloadInfo>> {
        self.state.bus.subscribe()
    }
}

fn to_info(
    entry: &Entry,
    controllers: &HashMap<String, Controller>,
    live: Option<(u64, u64)>,
) -> DownloadInfo {
    let paused = entry.status == EntryStatus::Downloading
        && controllers
            .get(&entry.id)
            .is_some_and(|controller| controller.is_paused());
    let status = if paused {
        DownloadStatus::Paused
    } else {
        match entry.status {
            EntryStatus::Downloading => DownloadStatus::Downloading,
            EntryStatus::Completed => DownloadStatus::Completed,
            EntryStatus::Cancelled => DownloadStatus::Cancelled,
            EntryStatus::Failed => DownloadStatus::Failed,
        }
    };
    let (size, done_bytes) = live.unwrap_or((0, 0));
    DownloadInfo {
        id: entry.id.clone(),
        url: entry.url.clone(),
        dest: entry.dest.to_string_lossy().into_owned(),
        status,
        size,
        done_bytes,
        sha256: String::new(),
        error: None,
    }
}

fn snapshot_info(
    entries: &[Entry],
    controllers: &HashMap<String, Controller>,
    live: &HashMap<String, (u64, u64)>,
) -> Vec<DownloadInfo> {
    entries
        .iter()
        .map(|entry| to_info(entry, controllers, live.get(&entry.id).copied()))
        .collect()
}

async fn emit_snapshot(state: &DaemonState, id: &str, total: u64, done: u64, finished: bool) {
    let controllers = state.controllers.lock().await;
    let mut live = state.live_bytes.lock().await;
    if !finished {
        live.insert(id.to_string(), (total, done));
    }
    let registry = state.registry.lock().await;
    let snapshot = snapshot_info(&registry.entries, &controllers, &live);
    let _ = state.bus.send(snapshot);
}

/// Push the current view to every watcher without touching live progress.
async fn broadcast_snapshot(state: &DaemonState) {
    let controllers = state.controllers.lock().await;
    let live = state.live_bytes.lock().await;
    let registry = state.registry.lock().await;
    let _ = state
        .bus
        .send(snapshot_info(&registry.entries, &controllers, &live));
}

async fn complete_download(
    state: &DaemonState,
    entry: &Entry,
    outcome: Result<shard_core::engine::DownloadOutcome, shard_core::engine::DownloadError>,
) {
    let (status, final_url, size, sha256) = match outcome {
        Ok(outcome) => match outcome.status {
            OutcomeStatus::Completed => {
                crate::cli::notify::download_finished(&outcome);
                (
                    EntryStatus::Completed,
                    Some(outcome.final_url.clone()),
                    Some(outcome.size),
                    Some(outcome.sha256.clone()),
                )
            }
            OutcomeStatus::Cancelled => {
                crate::cli::notify::download_finished(&outcome);
                (
                    EntryStatus::Cancelled,
                    Some(outcome.final_url),
                    Some(0),
                    Some(String::new()),
                )
            }
        },
        Err(err) => {
            crate::cli::notify::download_failed(&entry.url, &err.to_string());
            (EntryStatus::Failed, None, None, None)
        }
    };
    let mut registry = state.registry.lock().await;
    let _ = registry.update(&entry.id, |entry| {
        entry.status = status;
        entry.updated_at = iso_now();
    });
    drop(registry);
    let _ = state.history.lock().await.record(&HistoryEntry {
        id: entry.id.clone(),
        url: entry.url.clone(),
        final_url,
        dest: entry.dest.clone(),
        status,
        size: size.unwrap_or(0),
        sha256,
        started_at: entry.started_at.clone(),
        updated_at: iso_now(),
    });
    state.controllers.lock().await.remove(&entry.id);
    emit_snapshot(state, &entry.id, 0, 0, true).await;
}

fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        PathBuf::from(home).join(rest)
    } else {
        PathBuf::from(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};

    const RESOLVE_BODY: &str = "012345678";

    /// Redirecting HTTP server: `/src` bounces to `/final`, which serves a
    /// fixed body with a known content length. Counts every accepted socket.
    struct SlimServer {
        addr: String,
        hits: Arc<AtomicUsize>,
    }

    impl SlimServer {
        fn spawn() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let hits = Arc::new(AtomicUsize::new(0));
            let counter = hits.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(mut stream) = stream else { break };
                    counter.fetch_add(1, Ordering::SeqCst);
                    respond(&mut stream);
                }
            });
            Self {
                addr: addr.to_string(),
                hits,
            }
        }

        fn url(&self, path: &str) -> String {
            format!("http://{}{path}", self.addr)
        }

        fn request_count(&self) -> usize {
            self.hits.load(Ordering::SeqCst)
        }
    }

    fn respond(stream: &mut TcpStream) {
        let mut buf = [0u8; 2048];
        let Ok(n) = stream.read(&mut buf) else { return };
        let request = String::from_utf8_lossy(&buf[..n]);
        let path = request
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap_or("/");
        let response = match path {
            "/src" => {
                "HTTP/1.1 302 Found\r\nLocation: /final\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_string()
            }
            "/final" => format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{RESOLVE_BODY}",
                RESOLVE_BODY.len()
            ),
            _ => "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_string(),
        };
        let _ = stream.write_all(response.as_bytes());
    }

    fn assert_resolved(response: &Response, server: &SlimServer) {
        match response {
            Response::Resolved {
                original,
                resolved_url,
                content_length,
            } => {
                assert_eq!(original, &server.url("/src"));
                assert_eq!(resolved_url, &server.url("/final"));
                assert_eq!(*content_length, RESOLVE_BODY.len() as u64);
            }
            other => panic!("expected a resolved reply, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn daemon_resolve_misses_then_hits_then_refreshes_after_expiry() {
        unsafe { std::env::set_var("XDG_DATA_HOME", "/tmp/opencode/shard-daemon-resolve-test") };
        let server = SlimServer::spawn();
        let cache = UrlCache::new(Duration::from_millis(150));
        let backend =
            DaemonBackend::assemble(DownloadManager::new().unwrap(), Config::default(), cache)
                .unwrap();

        // A cold cache is a miss: the resolver talks to the remote.
        let first = backend.resolve_url(&server.url("/src")).await;
        assert_resolved(&first, &server);
        let after_miss = server.request_count();
        assert!(after_miss > 0);

        // A warm cache is a hit: the reply is served without new requests.
        let second = backend.resolve_url(&server.url("/src")).await;
        assert_eq!(second, first);
        assert_eq!(server.request_count(), after_miss);

        // Once the entry ages past its TTL the daemon resolves again.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let third = backend.resolve_url(&server.url("/src")).await;
        assert_eq!(third, first);
        assert!(
            server.request_count() > after_miss,
            "an expired cache entry must be refreshed from the remote"
        );
    }
}
