use crate::engine::error::{DownloadError, DownloadResult};
use crate::engine::http::EngineHttp;
use http::HeaderValue;
use reqwest::Client as HttpClient;

#[derive(Debug, Clone)]
pub struct RemoteMetadata {
    pub final_url: String,
    /// Total byte count when the source disclosed one; `None` when the content
    /// length is unknown and the download must stream until the stream ends.
    pub size: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub accepts_ranges: bool,
    pub content_disposition: Option<String>,
}

impl RemoteMetadata {
    /// The content length established during probing, or an error when the
    /// source never disclosed one. Only the chunked pool path may call this;
    /// unknown-length transfers are routed to the streaming path instead.
    pub fn known_size(&self) -> DownloadResult<u64> {
        self.size.ok_or_else(|| {
            DownloadError::InvalidArgument("remote did not disclose a content length".into())
        })
    }
}

pub struct RemoteResolver {
    client: HttpClient,
}

impl RemoteResolver {
    pub fn new() -> DownloadResult<Self> {
        let client = EngineHttp::client()?;
        Ok(Self { client })
    }

    pub fn with_client(client: HttpClient) -> Self {
        Self { client }
    }

    pub async fn resolve(&self, url: &str) -> DownloadResult<RemoteMetadata> {
        let final_url = self.resolve_redirects(url).await?;
        let probe = self.probe_range(&final_url).await?;
        let size = self.probe_size(&final_url).await?.or(probe.total);
        Ok(RemoteMetadata {
            size,
            etag: probe.etag,
            last_modified: probe.last_modified,
            accepts_ranges: probe.accepts_ranges,
            final_url,
            content_disposition: probe.content_disposition,
        })
    }

    async fn resolve_redirects(&self, url: &str) -> DownloadResult<String> {
        let response = self.client.head(url).send().await.map_err(|err| {
            if err.is_redirect() {
                DownloadError::InvalidArgument("too many redirects".into())
            } else {
                DownloadError::Http(err)
            }
        })?;
        let final_url = response.url().clone().to_string();
        Ok(final_url)
    }

    async fn probe_size(&self, url: &str) -> DownloadResult<Option<u64>> {
        let response = self.client.head(url).send().await?;
        // A server that rejects HEAD (405/501) still answers with an error
        // page that carries a Content-Length; only trust a successful reply.
        if !response.status().is_success() {
            return Ok(None);
        }
        let length = response
            .headers()
            .get(http::header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse::<u64>().ok());
        Ok(length)
    }

    async fn probe_range(&self, url: &str) -> DownloadResult<RangeProbe> {
        let response = self
            .client
            .get(url)
            .header(http::header::RANGE, "bytes=0-0")
            .send()
            .await?;
        let status = response.status();
        let etag = header_string(response.headers(), http::header::ETAG);
        let last_modified = header_string(response.headers(), http::header::LAST_MODIFIED);
        let content_disposition =
            header_string(response.headers(), http::header::CONTENT_DISPOSITION);
        let content_range = response
            .headers()
            .get(http::header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok());
        let mut accepts_ranges = false;
        let mut total = None;
        if status == http::StatusCode::PARTIAL_CONTENT
            && let Some(value) = content_range
            && value.starts_with("bytes")
        {
            accepts_ranges = true;
            total = value
                .split_once('/')
                .and_then(|(_, declared)| declared.parse::<u64>().ok());
        }
        Ok(RangeProbe {
            accepts_ranges,
            total,
            etag,
            last_modified,
            content_disposition,
        })
    }
}

#[derive(Debug)]
struct RangeProbe {
    accepts_ranges: bool,
    /// The source total reported in `Content-Range: bytes 0-0/{total}`, used
    /// as a fallback when the HEAD probe carried no content length.
    total: Option<u64>,
    etag: Option<String>,
    last_modified: Option<String>,
    content_disposition: Option<String>,
}

fn header_string(
    headers: &http::HeaderMap<HeaderValue>,
    name: http::header::HeaderName,
) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server that rejects HEAD (like many real ones) with an error page
    /// carrying its own Content-Length, and serves GET without range support.
    async fn spawn_head_rejecting_server() -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let read = socket.read(&mut buf).await.unwrap_or(0);
                    let request = String::from_utf8_lossy(&buf[..read]).to_string();
                    let response = if request.starts_with("HEAD") {
                        "HTTP/1.1 501 Not Implemented\r\nContent-Type: text/html\r\nContent-Length: 482\r\nConnection: close\r\n\r\n"
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 2048\r\nConnection: close\r\n\r\n"
                    };
                    let _ = socket.write_all(response.as_bytes()).await;
                });
            }
        });
        addr
    }

    #[tokio::test]
    async fn head_error_page_length_is_not_taken_as_the_size() {
        let addr = spawn_head_rejecting_server().await;
        let resolver = RemoteResolver::new().unwrap();
        let metadata = resolver
            .resolve(&format!("http://{addr}/file.bin"))
            .await
            .unwrap();
        assert_ne!(
            metadata.size,
            Some(482),
            "the error page length must never become the download size"
        );
    }
}
