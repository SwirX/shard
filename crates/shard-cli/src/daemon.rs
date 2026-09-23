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
use shard_rpc::{DownloadInfo, DownloadStatus, Request, Response, SegmentInfo, SegmentState};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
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
            headers: Vec::new(),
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

/// A control action the CLI can route through the daemon.
#[derive(Clone, Copy)]
pub enum DaemonControl {
    Pause,
    Resume,
    Cancel,
}

/// Send a control action to the running daemon, resolving `needle` (id or url)
/// against its live download list. Returns `None` when no daemon is listening.
pub async fn control(
    needle: &str,
    action: DaemonControl,
) -> anyhow::Result<Option<shard_rpc::Response>> {
    let socket = control_socket_path();
    let mut client = match shard_socket::Client::connect(&socket).await {
        Ok(client) => client,
        Err(_) => return Ok(None),
    };
    let id = match client.request(&Request::List).await? {
        Response::List { downloads } => downloads
            .iter()
            .rev()
            .find(|download| download.id == needle || download.url == needle)
            .map(|download| download.id.clone()),
        other => anyhow::bail!("unexpected daemon reply to list: {other:?}"),
    };
    let Some(id) = id else {
        return Ok(Some(Response::Error {
            code: "not_found".into(),
            message: format!("no download matches {needle:?}"),
        }));
    };
    let request = match action {
        DaemonControl::Pause => Request::Pause { id },
        DaemonControl::Resume => Request::Resume { id },
        DaemonControl::Cancel => Request::Cancel { id },
    };
    Ok(Some(client.request(&request).await?))
}

/// The daemon's live download list, or `None` when it is not listening.
pub async fn live_downloads() -> anyhow::Result<Option<Vec<DownloadInfo>>> {
    let socket = control_socket_path();
    let mut client = match shard_socket::Client::connect(&socket).await {
        Ok(client) => client,
        Err(_) => return Ok(None),
    };
    match client.request(&Request::List).await? {
        Response::List { downloads } => Ok(Some(downloads)),
        other => anyhow::bail!("unexpected daemon reply to list: {other:?}"),
    }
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
    /// Smoothed transfer rate per download, updated as progress arrives.
    speeds: Arc<Mutex<HashMap<String, SpeedSample>>>,
    global_limit: Option<RateLimiter>,
    bus: broadcast::Sender<Vec<DownloadInfo>>,
    /// Authoritative byte-range telemetry per download, mirrored from the
    /// engine's progress stream and read by every snapshot.
    segments: Arc<Mutex<HashMap<String, SegmentMap>>>,
}

/// Segment layout and progress for one download. The revision changes when
/// the topology changes, so clients can drop animations built on an old one.
#[derive(Clone, Default)]
struct SegmentMap {
    revision: u64,
    segments: Vec<SegmentInfo>,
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
                speeds: Arc::new(Mutex::new(HashMap::new())),
                global_limit,
                bus,
                segments: Arc::new(Mutex::new(HashMap::new())),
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
        connections: Option<u32>,
        rate_limit: Option<u64>,
        headers: Vec<(String, String)>,
    ) -> Response {
        if let Err(rejection) = validate_source_url(url) {
            return rejection.into_response();
        }
        let (dest_path, routing) = self.resolve_dest(dest);
        if let Err(rejection) = validate_destination(&dest_path) {
            return rejection.into_response();
        }
        // Only acknowledge a hand-off that can actually land: an unwritable
        // destination must fail synchronously so the browser keeps its copy.
        if let Err(err) = shard_core::engine::disk::check_writable(&dest_path) {
            return Rejection {
                code: "destination_unwritable",
                message: format!("cannot write to {}: {err}", dest_path.display()),
            }
            .into_response();
        }
        let context = match validate_browser_context(headers) {
            Ok(context) => context,
            Err(rejection) => return rejection.into_response(),
        };
        let id = new_id();
        let options = DownloadOptions {
            url: url.to_string(),
            dest_path: dest_path.clone(),
            chunk_size: self.conf.download.chunk_size,
            connections: connections
                .map(|value| value as usize)
                .unwrap_or(self.conf.download.connections),
            max_attempts: self.conf.download.max_attempts,
            retry_base_delay: Duration::from_millis(self.conf.download.retry_base_ms),
            retry_max_delay: Duration::from_millis(self.conf.download.retry_max_ms),
            checkpoint_interval: Duration::from_millis(self.conf.download.checkpoint_ms),
            resume: self.conf.download.resume,
            routing,
            rate_limit_bytes_per_sec: rate_limit.unwrap_or(self.conf.download.rate_limit),
            global_limiter: self.state.global_limit.clone(),
            auth: daemon_auth(&self.conf),
            cookies: context.cookies,
            proxy: non_empty_daemon(&self.conf.download.proxy),
            mirrors: self.conf.download.mirrors.clone(),
            headers: context.headers,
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
            size: 0,
            downloaded: 0,
            sha256: None,
            error: None,
        };
        let mut registry = self.state.registry.lock().await;
        let _ = registry.add(&entry);
        drop(registry);

        let state = self.state.clone();
        let forwarder_id = id.clone();
        let forwarder = state.clone();
        tokio::spawn(async move {
            let mut chunk_written: HashMap<usize, u64> = HashMap::new();
            let mut segments: Vec<SegmentInfo> = Vec::new();
            let mut total = 0u64;
            let mut last_emit = Instant::now() - Duration::from_millis(250);
            while let Some(event) = progress_rx.recv().await {
                match event {
                    ProgressEvent::Start { total: t, .. } => total = t,
                    ProgressEvent::Plan {
                        total: t,
                        chunk_size,
                        downloaded,
                    } => {
                        total = t;
                        // The engine's own chunk layout is the only source of
                        // segment boundaries; seed it with resumed bytes.
                        for (index, bytes) in downloaded.iter().enumerate() {
                            chunk_written.insert(index, *bytes);
                        }
                        segments = plan_segments(&forwarder_id, t, chunk_size, &downloaded);
                    }
                    ProgressEvent::ChunkStarted { worker, index } => {
                        if let Some(segment) = segments.get_mut(index) {
                            segment.state = SegmentState::Downloading;
                            segment.connection = Some(worker as u32);
                            segment.attempts += 1;
                        }
                    }
                    ProgressEvent::ChunkAdvanced { index, written, .. } => {
                        chunk_written.insert(index, written);
                        if let Some(segment) = segments.get_mut(index) {
                            segment.downloaded = written;
                        }
                    }
                    ProgressEvent::ChunkComplete { index, .. } => {
                        if let Some(segment) = segments.get_mut(index) {
                            segment.downloaded = segment.end - segment.start;
                            segment.state = SegmentState::Complete;
                            segment.connection = None;
                            chunk_written.insert(index, segment.downloaded);
                        }
                    }
                }
                if last_emit.elapsed() >= Duration::from_millis(250) {
                    publish_segments(&forwarder, &forwarder_id, &segments).await;
                    let done: u64 = chunk_written.values().sum();
                    emit_snapshot(&forwarder, &forwarder_id, total, done, false).await;
                    last_emit = Instant::now();
                }
            }
            publish_segments(&forwarder, &forwarder_id, &segments).await;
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
        resolve_dest_for(&self.conf, dest)
    }

    async fn list(&self) -> Response {
        Response::List {
            downloads: self.current_snapshot().await,
        }
    }

    async fn status(&self, needle: &str) -> Response {
        let speeds = self.state.speeds.lock().await;
        let controllers = self.state.controllers.lock().await;
        let live = self.state.live_bytes.lock().await;
        let registry = self.state.registry.lock().await;
        let segments = self.state.segments.lock().await;
        match registry.by_id_or_url(needle) {
            Some(entry) => Response::Status {
                download: Some(Box::new(to_info(
                    entry,
                    &controllers,
                    live.get(&entry.id).copied(),
                    &speeds,
                    segments.get(&entry.id),
                ))),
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
        // Pausing or resuming changes the measurement baseline: drop the
        // speed sample so the next rate is measured from a fresh one instead
        // of mixing in the pause gap or the post-resume burst.
        if matches!(response, Response::Ack { .. }) {
            self.state.speeds.lock().await.remove(id);
            broadcast_snapshot(&self.state).await;
        }
        response
    }

    async fn current_snapshot(&self) -> Vec<DownloadInfo> {
        let speeds = self.state.speeds.lock().await;
        let controllers = self.state.controllers.lock().await;
        let live = self.state.live_bytes.lock().await;
        let registry = self.state.registry.lock().await;
        let segments = self.state.segments.lock().await;
        snapshot_info(&registry.entries, &controllers, &live, &speeds, &segments)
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
                connections,
                rate_limit,
                headers,
            } => {
                self.start_download(&url, dest, connections, rate_limit, headers)
                    .await
            }
            Request::List => self.list().await,
            Request::Status { id } => self.status(&id).await,
            Request::Pause { id } => self.control(&id, Controller::pause).await,
            Request::Resume { id } => self.control(&id, Controller::resume).await,
            Request::Cancel { id } => self.control(&id, Controller::cancel).await,
            Request::Resolve { url } => self.resolve_url(&url).await,
            Request::Version => Response::Version {
                protocol: shard_rpc::PROTOCOL_VERSION,
                app: format!("shard {}", env!("CARGO_PKG_VERSION")),
            },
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

/// Smoothed transfer rate for one download, fed by successive snapshots.
#[derive(Clone, Copy, Default)]
struct SpeedSample {
    done: u64,
    at: Option<Instant>,
    speed: u64,
}

fn to_info(
    entry: &Entry,
    controllers: &HashMap<String, Controller>,
    live: Option<(u64, u64)>,
    speeds: &HashMap<String, SpeedSample>,
    segments: Option<&SegmentMap>,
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
    let (size, done_bytes) = live.unwrap_or((entry.size, entry.downloaded));
    let filename = entry
        .final_dest
        .as_ref()
        .and_then(|path| path.file_name())
        .map(|name| name.to_string_lossy().into_owned())
        .or_else(|| file_name_from_url(&entry.url))
        .unwrap_or_else(|| "download".to_string());
    let path = entry
        .final_dest
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_default();
    let speed = match status {
        DownloadStatus::Downloading => speeds
            .get(&entry.id)
            .map(|sample| sample.speed)
            .unwrap_or(0),
        _ => 0,
    };
    let eta = (size > done_bytes && speed > 0).then(|| (size - done_bytes).div_ceil(speed));
    DownloadInfo {
        id: entry.id.clone(),
        url: entry.url.clone(),
        dest: entry.dest.to_string_lossy().into_owned(),
        status,
        size,
        done_bytes,
        sha256: entry.sha256.clone().unwrap_or_default(),
        error: entry.error.clone(),
        filename: filename.clone(),
        path,
        mime: mime_from_name(&filename),
        speed,
        eta,
        segments: segments.map(|map| map.segments.clone()).unwrap_or_default(),
        segmentation_revision: segments.map(|map| map.revision).unwrap_or(0),
    }
}

/// Last path component of a URL, when it looks like a file name.
fn file_name_from_url(url: &str) -> Option<String> {
    let path = url.split(['?', '#']).next()?;
    let name = path.rsplit('/').next()?;
    (!name.is_empty() && name.contains('.')).then(|| name.to_string())
}

/// Best-effort content type from the resolved file name.
fn mime_from_name(name: &str) -> Option<String> {
    let extension = name.rsplit_once('.')?.1.to_ascii_lowercase();
    let mime = match extension.as_str() {
        "mp4" | "m4v" => "video/mp4",
        "mkv" => "video/x-matroska",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "avi" => "video/x-msvideo",
        "mp3" => "audio/mpeg",
        "flac" => "audio/flac",
        "wav" => "audio/wav",
        "ogg" | "oga" => "audio/ogg",
        "m4a" => "audio/mp4",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "gif" => "image/gif",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "gz" | "tgz" => "application/gzip",
        "xz" => "application/x-xz",
        "zst" => "application/zstd",
        "tar" => "application/x-tar",
        "iso" => "application/x-iso9660-image",
        "json" => "application/json",
        "txt" | "md" => "text/plain",
        "m3u8" => "application/vnd.apple.mpegurl",
        "mpd" => "application/dash+xml",
        "parquet" => "application/vnd.apache.parquet",
        _ => return None,
    };
    Some(mime.to_string())
}

fn snapshot_info(
    entries: &[Entry],
    controllers: &HashMap<String, Controller>,
    live: &HashMap<String, (u64, u64)>,
    speeds: &HashMap<String, SpeedSample>,
    segments: &HashMap<String, SegmentMap>,
) -> Vec<DownloadInfo> {
    entries
        .iter()
        .map(|entry| {
            to_info(
                entry,
                controllers,
                live.get(&entry.id).copied(),
                speeds,
                segments.get(&entry.id),
            )
        })
        .collect()
}

/// Build the authoritative segment list from the engine's plan. Byte ranges
/// come from the chunk layout, never from the connection count.
fn plan_segments(
    download_id: &str,
    total: u64,
    chunk_size: u64,
    downloaded: &[u64],
) -> Vec<SegmentInfo> {
    downloaded
        .iter()
        .enumerate()
        .map(|(index, bytes)| {
            let start = index as u64 * chunk_size;
            let end = (start + chunk_size).min(total);
            SegmentInfo {
                id: format!("{download_id}:{index}"),
                start,
                end,
                downloaded: *bytes,
                state: if *bytes >= end - start {
                    SegmentState::Complete
                } else if *bytes > 0 {
                    SegmentState::Downloading
                } else {
                    SegmentState::Pending
                },
                connection: None,
                attempts: 0,
            }
        })
        .collect()
}

async fn publish_segments(state: &DaemonState, id: &str, segments: &[SegmentInfo]) {
    let mut map = state.segments.lock().await;
    let entry = map.entry(id.to_string()).or_default();
    if entry.segments.len() != segments.len() {
        entry.revision += 1;
    }
    entry.segments = segments.to_vec();
}

async fn emit_snapshot(state: &DaemonState, id: &str, total: u64, done: u64, finished: bool) {
    {
        let mut speeds = state.speeds.lock().await;
        let now = Instant::now();
        let sample = speeds.entry(id.to_string()).or_default();
        if finished {
            sample.speed = 0;
        } else if let Some(at) = sample.at {
            let elapsed = now.duration_since(at).as_secs_f64();
            if elapsed >= 0.2 {
                let instant = done.saturating_sub(sample.done) as f64 / elapsed;
                sample.speed = if sample.speed == 0 {
                    instant as u64
                } else {
                    (sample.speed as f64 * 0.7 + instant * 0.3) as u64
                };
                sample.done = done;
                sample.at = Some(now);
            }
        } else {
            sample.done = done;
            sample.at = Some(now);
        }
    }
    let speeds = state.speeds.lock().await;
    let controllers = state.controllers.lock().await;
    let mut live = state.live_bytes.lock().await;
    if !finished {
        live.insert(id.to_string(), (total, done));
    }
    let registry = state.registry.lock().await;
    let segments = state.segments.lock().await;
    let snapshot = snapshot_info(&registry.entries, &controllers, &live, &speeds, &segments);
    let _ = state.bus.send(snapshot);
}

/// Push the current view to every watcher without touching live progress.
async fn broadcast_snapshot(state: &DaemonState) {
    let speeds = state.speeds.lock().await;
    let controllers = state.controllers.lock().await;
    let live = state.live_bytes.lock().await;
    let registry = state.registry.lock().await;
    let segments = state.segments.lock().await;
    let _ = state.bus.send(snapshot_info(
        &registry.entries,
        &controllers,
        &live,
        &speeds,
        &segments,
    ));
}

async fn complete_download(
    state: &DaemonState,
    entry: &Entry,
    outcome: Result<shard_core::engine::DownloadOutcome, shard_core::engine::DownloadError>,
) {
    let (status, final_url, size, sha256, final_dest, failure) = match outcome {
        Ok(outcome) => match outcome.status {
            OutcomeStatus::Completed => {
                crate::cli::notify::download_finished(&outcome);
                (
                    EntryStatus::Completed,
                    Some(outcome.final_url.clone()),
                    Some(outcome.size),
                    Some(outcome.sha256.clone()),
                    Some(outcome.dest_path.clone()),
                    None,
                )
            }
            OutcomeStatus::Cancelled => {
                crate::cli::notify::download_finished(&outcome);
                (
                    EntryStatus::Cancelled,
                    Some(outcome.final_url),
                    Some(0),
                    Some(String::new()),
                    None,
                    None,
                )
            }
        },
        Err(err) => {
            let reason = err.to_string();
            crate::cli::notify::download_failed(&entry.url, &reason);
            (EntryStatus::Failed, None, None, None, None, Some(reason))
        }
    };
    let mut registry = state.registry.lock().await;
    let _ = registry.update(&entry.id, |entry| {
        entry.status = status;
        if status == EntryStatus::Completed {
            entry.size = size.unwrap_or(0);
            entry.downloaded = entry.size;
            entry.sha256 = sha256.clone();
        }
        if let Some(dest) = final_dest {
            entry.final_dest = Some(dest);
        }
        entry.error = failure;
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

/// A rejected request, small enough that clippy keeps quiet and converted to
/// a protocol error only at the edge.
#[derive(Debug)]
struct Rejection {
    code: &'static str,
    message: String,
}

impl Rejection {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    fn into_response(self) -> Response {
        Response::Error {
            code: self.code.into(),
            message: self.message,
        }
    }
}

/// Browser request context split into what the engine understands.
struct BrowserContext {
    cookies: Vec<shard_core::engine::http::Cookie>,
    headers: Vec<(String, String)>,
}

/// Only plain http(s) sources are accepted: the engine must never be pointed
/// at file:// or other local schemes through the daemon socket.
fn validate_source_url(url: &str) -> Result<(), Rejection> {
    let trimmed = url.trim();
    let plain_http = trimmed.starts_with("http://") || trimmed.starts_with("https://");
    if !plain_http
        || trimmed.len() > 8192
        || trimmed.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(Rejection::new(
            "invalid_url",
            "only plain http(s) urls are accepted",
        ));
    }
    Ok(())
}

/// The daemon writes wherever it is told, so a destination must be absolute
/// and must not climb out of itself with `..` components.
fn validate_destination(path: &Path) -> Result<(), Rejection> {
    let climbs = path
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir));
    if !path.is_absolute() || climbs {
        return Err(Rejection::new(
            "invalid_dest",
            "destination must be an absolute path without '..'",
        ));
    }
    Ok(())
}

const MAX_FORWARDED_HEADERS: usize = 16;
const MAX_HEADER_VALUE: usize = 8 * 1024;

/// Headers a browser may forward for its own request, and the only ones
/// accepted: anything else (notably Authorization) is refused so a frontend
/// cannot smuggle credentials past the daemon's own auth configuration.
const FORWARDED_HEADERS: &[&str] = &[
    "accept",
    "accept-language",
    "cookie",
    "origin",
    "referer",
    "user-agent",
];

/// Split browser context into engine cookies and plain headers, rejecting
/// anything that could inject extra request lines or unexpected headers.
fn validate_browser_context(headers: Vec<(String, String)>) -> Result<BrowserContext, Rejection> {
    if headers.len() > MAX_FORWARDED_HEADERS {
        return Err(Rejection::new(
            "invalid_headers",
            format!("at most {MAX_FORWARDED_HEADERS} headers may be forwarded"),
        ));
    }
    let mut context = BrowserContext {
        cookies: Vec::new(),
        headers: Vec::new(),
    };
    for (name, value) in headers {
        let name = name.trim().to_ascii_lowercase();
        if !FORWARDED_HEADERS.contains(&name.as_str()) {
            return Err(Rejection::new(
                "invalid_headers",
                format!("header {name:?} may not be forwarded"),
            ));
        }
        if value.len() > MAX_HEADER_VALUE || value.chars().any(|c| c.is_control()) {
            return Err(Rejection::new(
                "invalid_headers",
                format!("header {name:?} has an invalid value"),
            ));
        }
        if name == "cookie" {
            for pair in value.split(';') {
                let pair = pair.trim();
                if pair.is_empty() {
                    continue;
                }
                let (cookie_name, cookie_value) = pair.split_once('=').unwrap_or((pair, ""));
                context.cookies.push(shard_core::engine::http::Cookie {
                    name: cookie_name.trim().to_string(),
                    value: cookie_value.trim().to_string(),
                });
            }
        } else {
            context.headers.push((name, value));
        }
    }
    Ok(context)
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

/// Destination resolution shared by starts and re-attaches. An explicit
/// directory keeps filetype routing: that is how the original request was
/// placed, so a resumed request lands on the same file (and finds its sidecar)
/// instead of writing a second copy next to the routed one.
fn resolve_dest_for(conf: &Config, dest: Option<String>) -> (PathBuf, Option<FiletypeRouting>) {
    match dest {
        Some(dest) => {
            let path = expand_tilde(&dest);
            if path.is_dir() {
                (path, Some(routing_for(conf)))
            } else {
                (path, None)
            }
        }
        None => (
            expand_tilde(&conf.download.download_dir),
            Some(routing_for(conf)),
        ),
    }
}

fn routing_for(conf: &Config) -> FiletypeRouting {
    FiletypeRouting {
        dirs: [
            ("video", conf.filetype.video.as_str()),
            ("image", conf.filetype.image.as_str()),
            ("audio", conf.filetype.audio.as_str()),
            ("archive", conf.filetype.archive.as_str()),
            ("document", conf.filetype.document.as_str()),
            ("other", conf.filetype.other.as_str()),
        ]
        .into_iter()
        .map(|(category, leaf)| (category.to_string(), leaf.to_string()))
        .collect(),
        other: conf.filetype.other.clone(),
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

    fn entry(url: &str, final_dest: Option<&str>) -> Entry {
        Entry {
            id: "dl-1".into(),
            url: url.into(),
            dest: PathBuf::from("/tmp/downloads"),
            final_dest: final_dest.map(PathBuf::from),
            status: EntryStatus::Downloading,
            pid: 1,
            started_at: String::new(),
            updated_at: String::new(),
            size: 0,
            downloaded: 0,
            sha256: None,
            error: None,
        }
    }

    #[test]
    fn directory_destinations_keep_filetype_routing() {
        let conf = Config::default();
        let dir = std::env::temp_dir().join("shard-daemon-dest-test-dir");
        std::fs::create_dir_all(&dir).unwrap();

        let (path, routing) = resolve_dest_for(&conf, Some(dir.to_string_lossy().into_owned()));
        assert_eq!(path, dir);
        assert!(
            routing.is_some(),
            "an existing directory must keep filetype routing"
        );

        let file = dir.join("explicit.bin");
        let (path, routing) = resolve_dest_for(&conf, Some(file.to_string_lossy().into_owned()));
        assert_eq!(path, file);
        assert!(routing.is_none(), "a file path is used as-is");

        let (path, routing) = resolve_dest_for(&conf, None);
        assert_eq!(path, expand_tilde(&conf.download.download_dir));
        assert!(routing.is_some(), "the default download dir is routed");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn plan_segments_cover_the_file_once_and_seed_resumed_bytes() {
        let segments = plan_segments("dl", 1000, 256, &[256, 100, 0, 0]);
        assert_eq!(segments.len(), 4);
        assert_eq!(segments[0].start, 0);
        assert_eq!(segments[0].end, 256);
        assert_eq!(
            segments[3].end, 1000,
            "the last segment is clipped to the size"
        );
        for window in segments.windows(2) {
            assert_eq!(window[0].end, window[1].start);
        }
        assert_eq!(segments[0].state, SegmentState::Complete);
        assert_eq!(segments[1].state, SegmentState::Downloading);
        assert_eq!(segments[1].downloaded, 100);
        assert_eq!(segments[2].state, SegmentState::Pending);
        assert_eq!(segments[0].id, "dl:0");
    }

    #[test]
    fn only_plain_http_sources_are_accepted() {
        assert!(validate_source_url("https://example.com/a.bin").is_ok());
        assert!(validate_source_url("http://127.0.0.1:8080/a.bin").is_ok());
        assert!(validate_source_url("file:///etc/passwd").is_err());
        assert!(validate_source_url("ftp://example.com/a").is_err());
        assert!(validate_source_url("https://example.com/a b").is_err());
        assert!(validate_source_url("https://example.com/\r\nX: y").is_err());
    }

    #[test]
    fn destinations_must_be_absolute_and_cannot_climb() {
        assert!(validate_destination(Path::new("/home/user/Downloads")).is_ok());
        assert!(validate_destination(Path::new("relative/dir")).is_err());
        assert!(validate_destination(Path::new("/home/user/../etc")).is_err());
    }

    #[test]
    fn browser_context_splits_cookies_and_rejects_credentials() {
        let context = validate_browser_context(vec![
            ("Cookie".into(), "session=abc; theme=dark".into()),
            ("Referer".into(), "https://example.com/page".into()),
        ])
        .expect("context is valid");
        assert_eq!(context.cookies.len(), 2);
        assert_eq!(context.cookies[0].name, "session");
        assert_eq!(context.cookies[1].value, "dark");
        assert_eq!(
            context.headers,
            vec![("referer".into(), "https://example.com/page".into())]
        );

        assert!(
            validate_browser_context(vec![("Authorization".into(), "Bearer x".into())]).is_err()
        );
        assert!(
            validate_browser_context(vec![("Cookie".into(), "a=b\r\nX-Evil: 1".into())]).is_err()
        );
        let too_many: Vec<(String, String)> =
            (0..17).map(|i| (format!("x{i}"), "v".into())).collect();
        assert!(validate_browser_context(too_many).is_err());
    }

    #[test]
    fn info_carries_filename_mime_speed_and_eta() {
        let entry = entry("https://example.com/files/archive.zip?token=1", None);
        let mut speeds = HashMap::new();
        speeds.insert(
            "dl-1".to_string(),
            SpeedSample {
                done: 1_000,
                at: None,
                speed: 2_000,
            },
        );
        let info = to_info(
            &entry,
            &HashMap::new(),
            Some((10_000, 4_000)),
            &speeds,
            None,
        );
        assert_eq!(info.filename, "archive.zip");
        assert_eq!(info.mime.as_deref(), Some("application/zip"));
        assert_eq!(info.speed, 2_000);
        assert_eq!(info.eta, Some(3));
    }

    #[test]
    fn final_destination_wins_over_the_url_name() {
        let entry = entry(
            "https://example.com/a.bin",
            Some("/tmp/downloads/Other/real-name.mp4"),
        );
        let info = to_info(&entry, &HashMap::new(), None, &HashMap::new(), None);
        assert_eq!(info.filename, "real-name.mp4");
        assert_eq!(info.path, "/tmp/downloads/Other/real-name.mp4");
        assert_eq!(info.mime.as_deref(), Some("video/mp4"));
        assert_eq!(info.eta, None);
    }
}
