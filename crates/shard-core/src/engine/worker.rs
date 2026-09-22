use super::control::Controller;
use super::dispatch::ChunkDispatcher;
use super::error::{DownloadError, DownloadResult};
use super::metadata::RemoteMetadata;
use super::progress::ProgressEvent;
use super::retry::RetryPolicy;
use super::writer::PositionalWriter;
use http::header::{CONTENT_RANGE, RANGE};
use reqwest::Client as HttpClient;
use std::sync::Arc;
use tokio::sync::mpsc;

pub struct PoolConfig {
    pub connections: usize,
    pub retry: RetryPolicy,
    pub rate: Option<super::rate::RateLimiter>,
}

pub struct WorkerPool {
    queue: Arc<ChunkDispatcher>,
    http: HttpClient,
    writer: Arc<PositionalWriter>,
    metadata: Arc<RemoteMetadata>,
    controller: Controller,
    config: PoolConfig,
    progress_tx: Option<mpsc::Sender<ProgressEvent>>,
}

impl WorkerPool {
    pub fn new(
        http: HttpClient,
        metadata: Arc<RemoteMetadata>,
        dispatcher: Arc<ChunkDispatcher>,
        writer: Arc<PositionalWriter>,
        controller: Controller,
        config: PoolConfig,
        progress_tx: Option<mpsc::Sender<ProgressEvent>>,
    ) -> Self {
        Self {
            queue: dispatcher,
            http,
            writer,
            metadata,
            controller,
            config,
            progress_tx,
        }
    }

    pub async fn run(self) -> DownloadResult<()> {
        let pool = Arc::new(self);
        let workers = tokio::spawn({
            let pool = Arc::clone(&pool);
            async move { pool.join_workers().await }
        });
        tokio::pin!(workers);
        tokio::select! {
            result = &mut workers => result
                .map_err(|join_err| DownloadError::Io(std::io::Error::other(join_err.to_string())))?,
            _ = pool.controller.cancelled() => {
                pool.queue.shutdown();
                let _ = workers.await;
                Ok(())
            }
        }
    }

    async fn join_workers(self: &Arc<Self>) -> DownloadResult<()> {
        let mut handles = Vec::with_capacity(self.config.connections);
        for worker_id in 0..self.config.connections {
            let worker = Arc::clone(self);
            handles.push(tokio::spawn(
                async move { worker.run_worker(worker_id).await },
            ));
        }
        for handle in handles {
            handle.await.map_err(|join_err| {
                DownloadError::Io(std::io::Error::other(join_err.to_string()))
            })?;
        }
        if self.queue.ranges_rejected() {
            return Err(DownloadError::RangeUnsupported);
        }
        if self.queue.failed_count() > 0 {
            return Err(DownloadError::ChunksFailed(self.queue.failed_count()));
        }
        Ok(())
    }

    async fn run_worker(self: &Arc<Self>, worker_id: usize) {
        loop {
            self.controller.wait_while_paused().await;
            if self.controller.is_cancelled() {
                break;
            }
            let index = match self.queue.take().await {
                Some(index) => index,
                None => break,
            };
            if self.work_chunk(worker_id, index).await.is_aborting() {
                break;
            }
        }
    }

    async fn work_chunk(self: &Arc<Self>, worker_id: usize, index: usize) -> ChunkExit {
        if let Some(tx) = &self.progress_tx {
            let _ = tx.try_send(ProgressEvent::ChunkStarted {
                worker: worker_id,
                index,
            });
        }
        let attempts = self.queue.attempt(index);
        let chunk = self.queue.chunk(index).clone();
        match self.download_chunk(&chunk, index, worker_id).await {
            Ok(()) => {
                self.queue.settle_complete(index);
                ChunkExit::Completed
            }
            Err(DownloadError::RangeUnsupported) => {
                self.queue.reject_ranges();
                ChunkExit::RangesRejected
            }
            Err(_) if self.controller.is_cancelled() => ChunkExit::Aborted,
            Err(_) if attempts < self.config.retry.max_attempts as u64 => {
                match self
                    .controller
                    .delay(self.config.retry.next_delay(attempts as u32))
                    .await
                {
                    Ok(()) => {
                        self.queue.requeue(index).await;
                        ChunkExit::Completed
                    }
                    Err(_) => ChunkExit::Aborted,
                }
            }
            Err(_) => {
                self.queue.settle_failed(index);
                ChunkExit::Failed
            }
        }
    }

    async fn download_chunk(
        self: &Arc<Self>,
        chunk: &super::planner::Chunk,
        index: usize,
        worker_id: usize,
    ) -> DownloadResult<()> {
        // Continue where a previous attempt, or the sidecar of a resumed
        // download, stopped: the bytes before `written` are already on disk.
        let mut written = self.queue.progress(index);
        let start = chunk.start + written;
        let end = chunk.end;
        if written >= chunk.range_len() {
            return Ok(());
        }
        let response = self
            .http
            .get(&self.metadata.final_url)
            .header(RANGE, format!("bytes={start}-{end}"))
            .send()
            .await?;
        let status = response.status();
        if status == http::StatusCode::OK {
            return Err(DownloadError::RangeUnsupported);
        }
        if status != http::StatusCode::PARTIAL_CONTENT {
            return Err(DownloadError::HttpStatus {
                status: status.as_u16(),
                url: self.metadata.final_url.clone(),
            });
        }
        validate_content_range(response.headers(), start, end, self.metadata.known_size()?)?;

        let mut stream = response.bytes_stream();
        let mut buffer = Vec::with_capacity(64 * 1024);
        while let Some(item) = self.controller.next_body_chunk(&mut stream).await? {
            let bytes = item?;
            buffer.extend_from_slice(&bytes);
            if buffer.len() >= 32 * 1024 {
                self.flush_buffer(&mut buffer, &mut written, chunk.start, index, worker_id)
                    .await?;
            }
            if let Some(tx) = &self.progress_tx {
                let _ = tx.try_send(ProgressEvent::ChunkAdvanced {
                    worker: worker_id,
                    index,
                    written,
                });
            }
        }
        self.flush_buffer(&mut buffer, &mut written, chunk.start, index, worker_id)
            .await?;
        let expected_len = chunk.range_len();
        if written != expected_len {
            return Err(DownloadError::InvalidArgument(format!(
                "chunk {index}: received {written} bytes, expected {expected_len}"
            )));
        }
        if let Some(tx) = &self.progress_tx {
            let _ = tx.try_send(ProgressEvent::ChunkComplete {
                worker: worker_id,
                index,
            });
        }
        Ok(())
    }

    async fn flush_buffer(
        self: &Arc<Self>,
        buffer: &mut Vec<u8>,
        written: &mut u64,
        chunk_start: u64,
        index: usize,
        worker_id: usize,
    ) -> DownloadResult<()> {
        if buffer.is_empty() {
            return Ok(());
        }
        let flushed_len = buffer.len() as u64;
        self.writer
            .write_at(std::mem::take(buffer), chunk_start + *written)
            .await?;
        *written += flushed_len;
        self.queue.record_progress(index, *written);
        if let Some(tx) = &self.progress_tx {
            let _ = tx.try_send(ProgressEvent::ChunkAdvanced {
                worker: worker_id,
                index,
                written: *written,
            });
        }
        if let Some(rate) = &self.config.rate {
            rate.acquire(flushed_len, &self.controller).await?;
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ChunkExit {
    Completed,
    Failed,
    Aborted,
    RangesRejected,
}

impl ChunkExit {
    fn is_aborting(&self) -> bool {
        matches!(self, ChunkExit::Aborted | ChunkExit::RangesRejected)
    }
}

pub fn validate_content_range(
    headers: &http::HeaderMap,
    expected_start: u64,
    expected_end: u64,
    total: u64,
) -> DownloadResult<()> {
    let value = headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .ok_or(DownloadError::RangeUnsupported)?;
    let spec = value
        .strip_prefix("bytes ")
        .ok_or(DownloadError::RangeUnsupported)?;
    let (range, declared_total) = spec
        .split_once('/')
        .ok_or(DownloadError::RangeUnsupported)?;
    let (start, end) = range
        .split_once('-')
        .ok_or(DownloadError::RangeUnsupported)?;
    let start = start
        .parse::<u64>()
        .map_err(|_| DownloadError::RangeUnsupported)?;
    let end = end
        .parse::<u64>()
        .map_err(|_| DownloadError::RangeUnsupported)?;
    if start != expected_start {
        return Err(DownloadError::RangeUnsupported);
    }
    if end != expected_end {
        return Err(DownloadError::InvalidArgument(format!(
            "content-range end {end} does not match requested end {expected_end}"
        )));
    }
    if declared_total.parse::<u64>() != Ok(total) {
        return Err(DownloadError::RangeUnsupported);
    }
    Ok(())
}
