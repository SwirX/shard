/// Wire protocol version. Bump on any breaking change to messages or framing;
/// peers must reject unknown major versions before reading anything else.
///
/// Version history:
/// - 1: initial daemon protocol (ping/list/start/watch).
/// - 2: additive fields only - `start` carries browser request headers,
///   `version` reports the protocol, and `DownloadInfo` gained filename,
///   path, mime, speed and eta. Older peers keep working because every new
///   field is optional on the wire.
/// - 3: `DownloadInfo` gained the authoritative segment map (`segments` with
///   byte ranges, per-segment progress, state, connection and attempts) plus
///   `segmentation_revision`. Additive: old peers ignore the fields.
pub const PROTOCOL_VERSION: u32 = 3;

pub mod framing;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Ping,
    Start {
        url: String,
        #[serde(default)]
        dest: Option<String>,
        #[serde(default)]
        connections: Option<u32>,
        #[serde(default)]
        rate_limit: Option<u64>,
        /// Request context captured by a browser frontend (Cookie, Referer,
        /// User-Agent, ...). Forwarded to the outbound transfer only: it is
        /// never stored in the registry, snapshots or logs.
        #[serde(default)]
        headers: Vec<(String, String)>,
    },
    List,
    Status {
        id: String,
    },
    Pause {
        id: String,
    },
    Resume {
        id: String,
    },
    Cancel {
        id: String,
    },
    /// Subscribe to `ServerEvent::Snapshot` broadcasts until the connection
    /// closes.
    Watch,
    /// Resolve a URL to its final destination without downloading.
    Resolve {
        url: String,
    },
    /// Report the protocol this peer speaks. A daemon that predates this
    /// request answers with an `unsupported` error, which clients must read
    /// as protocol 1.
    Version,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    Pong,
    Started {
        id: String,
    },
    List {
        downloads: Vec<DownloadInfo>,
    },
    Status {
        // Boxed: the segment map made DownloadInfo the largest variant by far.
        download: Option<Box<DownloadInfo>>,
    },
    /// Control request accepted for the given download.
    Ack {
        id: String,
    },
    Error {
        code: String,
        message: String,
    },
    Resolved {
        original: String,
        resolved_url: String,
        content_length: u64,
    },
    /// Answer to `Request::Version`.
    Version {
        protocol: u32,
        app: String,
    },
}

/// State the daemon pushes to `Watch` subscribers. The entries mirror the
/// registry rows so the GUI and extension never talk to the engine directly.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerEvent {
    Snapshot { downloads: Vec<DownloadInfo> },
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DownloadInfo {
    pub id: String,
    pub url: String,
    #[serde(default)]
    pub dest: String,
    pub status: DownloadStatus,
    #[serde(default)]
    pub size: u64,
    #[serde(default)]
    pub done_bytes: u64,
    #[serde(default)]
    pub sha256: String,
    #[serde(default)]
    pub error: Option<String>,
    /// Resolved file name, best effort while the transfer is still running.
    #[serde(default)]
    pub filename: String,
    /// Absolute path of the file when known (the final path once resolved).
    #[serde(default)]
    pub path: String,
    /// Content type, when the source or the file name discloses one.
    #[serde(default)]
    pub mime: Option<String>,
    /// Current transfer rate in bytes per second (0 when idle or finished).
    #[serde(default)]
    pub speed: u64,
    /// Estimated seconds remaining, when size and speed are both known.
    #[serde(default)]
    pub eta: Option<u64>,
    /// Byte-range plan the engine is actually transferring, in offset order.
    /// Frontends must render this as-is, never infer boundaries from the
    /// connection count.
    #[serde(default)]
    pub segments: Vec<SegmentInfo>,
    /// Increments whenever the segment topology changes, so a client can
    /// discard animations built from an older layout.
    #[serde(default)]
    pub segmentation_revision: u64,
}

/// Lifecycle of one byte-range segment.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentState {
    #[default]
    Pending,
    Downloading,
    Complete,
    Failed,
}

/// One authoritative byte-range segment of a download.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SegmentInfo {
    /// Stable within one download (download id + plan index).
    pub id: String,
    /// Inclusive first byte.
    pub start: u64,
    /// Exclusive end byte.
    pub end: u64,
    pub downloaded: u64,
    pub state: SegmentState,
    /// Connection (worker) currently assigned to the segment.
    #[serde(default)]
    pub connection: Option<u32>,
    /// How many times a worker has started this segment.
    #[serde(default)]
    pub attempts: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownloadStatus {
    Downloading,
    Paused,
    Completed,
    Cancelled,
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::framing::{decode_frame, encode_frame};

    #[test]
    fn protocol_version_is_current() {
        assert_eq!(PROTOCOL_VERSION, 3);
    }

    #[test]
    fn requests_round_trip_through_frames() {
        let requests = [
            Request::Ping,
            Request::Start {
                url: "https://example.com/f.bin".into(),
                dest: Some("/tmp/f.bin".into()),
                connections: Some(8),
                rate_limit: Some(1024 * 1024),
                headers: vec![("referer".into(), "https://example.com/".into())],
            },
            Request::Start {
                url: "https://example.com/g.bin".into(),
                dest: None,
                connections: None,
                rate_limit: None,
                headers: Vec::new(),
            },
            Request::List,
            Request::Status { id: "1a2b".into() },
            Request::Pause { id: "1a2b".into() },
            Request::Resume { id: "1a2b".into() },
            Request::Cancel { id: "1a2b".into() },
            Request::Watch,
        ];
        for request in requests {
            let frame = encode_frame(&request);
            assert_eq!(frame.last(), Some(&b'\n'));
            assert_eq!(decode_frame::<Request>(&frame).unwrap(), request);
        }
    }

    #[test]
    fn v1_payloads_still_decode_with_defaults() {
        let start: Request =
            serde_json::from_str(r#"{"type":"start","url":"https://example.com/f.bin"}"#).unwrap();
        assert_eq!(
            start,
            Request::Start {
                url: "https://example.com/f.bin".into(),
                dest: None,
                connections: None,
                rate_limit: None,
                headers: Vec::new(),
            }
        );
        let info: DownloadInfo = serde_json::from_str(
            r#"{"id":"x","url":"https://example.com/f.bin","status":"downloading"}"#,
        )
        .unwrap();
        assert_eq!(info.filename, "");
        assert_eq!(info.speed, 0);
        assert_eq!(info.eta, None);
        assert_eq!(info.mime, None);
    }

    #[test]
    fn responses_and_events_round_trip() {
        let info = DownloadInfo {
            id: "1a2b".into(),
            url: "https://example.com/f.bin".into(),
            dest: "/tmp/f.bin".into(),
            status: DownloadStatus::Downloading,
            size: 1024,
            done_bytes: 512,
            sha256: String::new(),
            error: None,
            filename: "f.bin".into(),
            path: "/tmp/f.bin".into(),
            mime: Some("application/octet-stream".into()),
            speed: 2048,
            eta: Some(1),
            segments: Vec::new(),
            segmentation_revision: 0,
        };
        for response in [
            Response::Pong,
            Response::Started { id: "1a2b".into() },
            Response::List {
                downloads: vec![info.clone()],
            },
            Response::Status {
                download: Some(Box::new(info.clone())),
            },
            Response::Ack { id: "1a2b".into() },
            Response::Error {
                code: "not_found".into(),
                message: "no such download".into(),
            },
        ] {
            assert_eq!(
                decode_frame::<Response>(&encode_frame(&response)).unwrap(),
                response
            );
        }
        let event = ServerEvent::Snapshot {
            downloads: vec![info],
        };
        assert_eq!(
            decode_frame::<ServerEvent>(&encode_frame(&event)).unwrap(),
            event
        );
    }
}
