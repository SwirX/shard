//! Unix-domain request/response server and client for the shard protocol.
//!
//! Each connection is a sequence of newline-framed JSON lines (see
//! `shard_rpc::framing`). The server owns a listener, accepts connections and
//! drives one `Handler` per connection; the client is a thin `request()`/response
//! pair used by the CLI, the GUI and the native-messaging host.

use async_trait::async_trait;
use shard_rpc::framing::{MAX_FRAME, decode_frame, encode_frame};
use shard_rpc::{DownloadInfo, Request, Response, ServerEvent};
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
pub use tokio::net::UnixListener;
use tokio::net::UnixStream;
use tokio::net::unix::ReadHalf;
use tokio::sync::broadcast;

#[async_trait]
pub trait Handler: Send + Sync + 'static {
    /// Handle one request. Returning `None` closes the connection; returning a
    /// response keeps it open for the next line.
    async fn handle(&self, request: Request) -> Option<Response>;

    /// Current download set, pushed to a client the moment it starts watching.
    async fn snapshot(&self) -> Vec<DownloadInfo>;

    /// Subscribe to download snapshots (see [`shard_rpc::Request::Watch`]).
    async fn watch(&self) -> Option<broadcast::Receiver<Vec<DownloadInfo>>>;
}

/// Accept connections forever, running each on its own task.
pub async fn serve(listener: UnixListener, handler: Arc<dyn Handler>) -> std::io::Result<()> {
    loop {
        let (stream, _) = listener.accept().await?;
        let handler = Arc::clone(&handler);
        tokio::spawn(async move {
            if let Err(err) = handle_connection(stream, handler).await {
                eprintln!("shard-socket: connection error: {err}");
            }
        });
    }
}

/// Read one newline-terminated frame, refusing lines over [`MAX_FRAME`] so a
/// local peer cannot grow the daemon's memory without bound.
async fn read_frame(reader: &mut BufReader<ReadHalf<'_>>) -> std::io::Result<Option<String>> {
    let mut line = Vec::new();
    let mut limited = reader.take(MAX_FRAME as u64 + 1);
    let read = limited.read_until(b'\n', &mut line).await?;
    if read == 0 {
        return Ok(None);
    }
    if line.len() > MAX_FRAME {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame exceeds MAX_FRAME",
        ));
    }
    Ok(Some(String::from_utf8_lossy(&line).into_owned()))
}

async fn handle_connection(
    mut stream: UnixStream,
    handler: Arc<dyn Handler>,
) -> std::io::Result<()> {
    let (reader, mut writer) = stream.split();
    let mut reader = BufReader::new(reader);
    while let Some(line) = read_frame(&mut reader).await? {
        if line.is_empty() {
            continue;
        }
        let Ok(request) = decode_frame::<Request>(line.as_bytes()) else {
            continue;
        };
        if request == Request::Watch {
            let snapshot = handler.snapshot().await;
            let frame = ServerEvent::Snapshot {
                downloads: snapshot,
            };
            writer.write_all(&encode_frame(&frame)).await?;
            writer.flush().await?;
            let mut events = handler.watch().await.ok_or_else(|| {
                std::io::Error::other("handler does not support streaming snapshots")
            })?;
            while let Ok(downloads) = events.recv().await {
                let frame = ServerEvent::Snapshot { downloads };
                writer.write_all(&encode_frame(&frame)).await?;
                writer.flush().await?;
            }
            return Ok(());
        }
        let Some(response) = handler.handle(request).await else {
            return Ok(());
        };
        writer.write_all(&encode_frame(&response)).await?;
        writer.flush().await?;
    }
    Ok(())
}

/// A connected protocol peer.
pub struct Client {
    stream: UnixStream,
}

impl Client {
    pub async fn connect(path: &Path) -> std::io::Result<Self> {
        let stream = UnixStream::connect(path).await?;
        Ok(Self { stream })
    }

    /// Send one request and wait for the daemon's response.
    pub async fn request(&mut self, request: &Request) -> std::io::Result<Response> {
        self.stream.write_all(&encode_frame(request)).await?;
        self.stream.flush().await?;
        let mut line = Vec::new();
        read_line(&mut self.stream, &mut line).await?;
        decode_frame::<Response>(&line).map_err(std::io::Error::other)
    }

    /// Send a [`Request::Watch`]; subsequent [`Self::next_event`] calls return
    /// the snapshot stream instead of a response.
    pub async fn watch(&mut self) -> std::io::Result<()> {
        self.stream
            .write_all(&encode_frame(&Request::Watch))
            .await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Read one server-pushed event (used after [`Self::watch`]).
    pub async fn next_event(&mut self) -> std::io::Result<ServerEvent> {
        let mut line = Vec::new();
        read_line(&mut self.stream, &mut line).await?;
        decode_frame::<ServerEvent>(&line).map_err(std::io::Error::other)
    }
}

async fn read_line(stream: &mut UnixStream, out: &mut Vec<u8>) -> std::io::Result<()> {
    out.clear();
    let mut byte = [0u8; 1];
    loop {
        let read = stream.read(&mut byte).await?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed before a full line arrived",
            ));
        }
        if byte[0] == b'\n' {
            return Ok(());
        }
        out.push(byte[0]);
        if out.len() > MAX_FRAME {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frame exceeds MAX_FRAME",
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PingHandler;

    #[async_trait]
    impl Handler for PingHandler {
        async fn handle(&self, request: Request) -> Option<Response> {
            match request {
                Request::Ping => Some(Response::Pong),
                _ => Some(Response::Error {
                    code: "unsupported".into(),
                    message: "only Ping is handled in tests".into(),
                }),
            }
        }

        async fn snapshot(&self) -> Vec<DownloadInfo> {
            Vec::new()
        }

        async fn watch(&self) -> Option<broadcast::Receiver<Vec<DownloadInfo>>> {
            None
        }
    }

    #[tokio::test]
    async fn ping_round_trips_over_a_unix_socket() {
        let dir = std::env::temp_dir().join("shard-socket-test-ping");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("control.sock");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();

        let handler: Arc<dyn Handler> = Arc::new(PingHandler);
        let serve = tokio::spawn(async move { serve(listener, handler).await });

        let mut client = Client::connect(&path).await.unwrap();
        assert_eq!(
            client.request(&Request::Ping).await.unwrap(),
            Response::Pong
        );

        client.stream.shutdown().await.unwrap();
        assert!(client.request(&Request::Ping).await.is_err());
        serve.abort();
        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn oversized_frames_are_refused() {
        let dir = std::env::temp_dir().join("shard-socket-test-oversize");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("control.sock");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();

        let handler: Arc<dyn Handler> = Arc::new(PingHandler);
        let serve = tokio::spawn(async move { serve(listener, handler).await });

        let mut stream = UnixStream::connect(&path).await.unwrap();
        let junk = vec![b'x'; MAX_FRAME + 32];
        // The server stops reading at the cap and closes, so the write may
        // fail; what matters is that nothing is served on this connection.
        let _ =
            tokio::time::timeout(std::time::Duration::from_secs(5), stream.write_all(&junk)).await;
        let mut buf = [0u8; 16];
        let read = tokio::time::timeout(std::time::Duration::from_secs(5), stream.read(&mut buf))
            .await
            .expect("the server closes the connection")
            .unwrap_or(0);
        assert_eq!(read, 0, "an oversized frame must not be answered");
        serve.abort();
        let _ = std::fs::remove_file(&path);
    }

    struct WatchHandler {
        snap: Vec<DownloadInfo>,
        bus: broadcast::Sender<Vec<DownloadInfo>>,
    }

    #[async_trait]
    impl Handler for WatchHandler {
        async fn handle(&self, request: Request) -> Option<Response> {
            match request {
                Request::Ping => Some(Response::Pong),
                _ => Some(Response::Error {
                    code: "unsupported".into(),
                    message: "only Ping is handled in tests".into(),
                }),
            }
        }

        async fn snapshot(&self) -> Vec<DownloadInfo> {
            self.snap.clone()
        }

        async fn watch(&self) -> Option<broadcast::Receiver<Vec<DownloadInfo>>> {
            Some(self.bus.subscribe())
        }
    }

    #[tokio::test]
    async fn watch_streams_snapshots_over_a_unix_socket() {
        let dir = std::env::temp_dir().join("shard-socket-test-watch");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("control.sock");
        let _ = std::fs::remove_file(&path);
        let listener = UnixListener::bind(&path).unwrap();

        let entry = DownloadInfo {
            id: "dl-1".into(),
            url: "https://example.test/one".into(),
            dest: "/tmp/one".into(),
            status: shard_rpc::DownloadStatus::Downloading,
            size: 10_000,
            done_bytes: 1024,
            sha256: String::new(),
            error: None,
            filename: "one".into(),
            path: "/tmp/one".into(),
            mime: None,
            speed: 0,
            eta: None,
            segments: Vec::new(),
            segmentation_revision: 0,
        };
        let (bus, _) = broadcast::channel(16);
        let handler: Arc<dyn Handler> = Arc::new(WatchHandler {
            snap: vec![entry.clone()],
            bus: bus.clone(),
        });
        let serve = tokio::spawn(async move { serve(listener, handler).await });

        let mut client = Client::connect(&path).await.unwrap();
        client.watch().await.unwrap();

        let first = client.next_event().await.unwrap();
        assert!(matches!(
            first,
            ServerEvent::Snapshot { downloads } if downloads == vec![entry.clone()]
        ));

        let _ = bus.send(vec![entry.clone()]);
        let second = client.next_event().await.unwrap();
        assert!(matches!(
            second,
            ServerEvent::Snapshot { downloads } if downloads == vec![entry]
        ));

        serve.abort();
        let _ = std::fs::remove_file(&path);
    }
}
