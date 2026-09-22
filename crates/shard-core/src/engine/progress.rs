#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgressEvent {
    Start {
        total: u64,
        chunk_size: u64,
    },
    ChunkStarted {
        worker: usize,
        index: usize,
    },
    ChunkAdvanced {
        worker: usize,
        index: usize,
        written: u64,
    },
    ChunkComplete {
        worker: usize,
        index: usize,
    },
    /// Sent once after the chunk plan exists: the authoritative byte-range
    /// layout plus how much of each chunk is already on disk (resume).
    /// Frontends derive segments from this, never from the worker count.
    Plan {
        total: u64,
        chunk_size: u64,
        downloaded: Vec<u64>,
    },
}
