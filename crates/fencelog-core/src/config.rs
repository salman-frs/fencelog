use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetryPolicy {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    /// Attempts per operation, including the first one.
    pub max_attempts: u32,
}

impl RetryPolicy {
    pub(crate) fn backoff(&self, failed_attempts: u32) -> Duration {
        let doublings = failed_attempts.saturating_sub(1).min(31);
        self.initial_backoff
            .saturating_mul(1 << doublings)
            .min(self.max_backoff)
    }
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            max_attempts: 10,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterConfig {
    /// Upper bound on the length of a segment. A batch is written as soon as it fills one, and
    /// records that do not fit wait for the next. A larger record gets a segment of its own.
    /// Values above [`MAX_SEGMENT_LEN`] count as [`MAX_SEGMENT_LEN`].
    ///
    /// [`MAX_SEGMENT_LEN`]: crate::format::MAX_SEGMENT_LEN
    pub max_batch_bytes: usize,
    /// A smaller batch is written once this long has passed since its first record and since
    /// the previous commit. Appenders that append again right after a commit then share one
    /// batch instead of splitting into batches that take turns.
    pub linger: Duration,
    /// Segment writes that may be in flight at once. With more than one, a batch is written
    /// without waiting for the previous one to be stored, which cuts latency and raises
    /// throughput at the cost of more, smaller segments. A claim writes one fence for each
    /// segment write the previous writer may still have in flight. Zero counts as one.
    pub pipeline_depth: u32,
    /// How long trimmed segments stay readable before they are deleted.
    pub deletion_grace: Duration,
    /// A claim fails with [`Error::Contended`](crate::Error::Contended) once this many of its
    /// fence writes found the slot taken, which keeps happening while an earlier writer commits.
    pub max_fence_attempts: u32,
    /// Merges runs of segments into chunks, so that reading a long log takes fewer requests.
    /// `None` turns compaction off.
    pub compaction: Option<CompactionConfig>,
    pub retry: RetryPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionConfig {
    /// Compaction starts once this many segments follow the last chunk, and a chunk replaces at
    /// most this many.
    pub chunk_segments: u64,
    /// Upper bound on the length of a chunk. A segment that does not fit starts the next chunk,
    /// and a larger segment gets a chunk of its own. Values above [`MAX_SEGMENT_LEN`] count as
    /// [`MAX_SEGMENT_LEN`].
    ///
    /// [`MAX_SEGMENT_LEN`]: crate::format::MAX_SEGMENT_LEN
    pub max_chunk_bytes: usize,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        CompactionConfig {
            chunk_segments: 1024,
            max_chunk_bytes: 16 << 20,
        }
    }
}

impl WriterConfig {
    pub(crate) fn pipeline_depth(&self) -> u32 {
        self.pipeline_depth.max(1)
    }
}

impl Default for WriterConfig {
    fn default() -> Self {
        WriterConfig {
            max_batch_bytes: 8 << 20,
            linger: Duration::from_millis(5),
            pipeline_depth: 1,
            deletion_grace: Duration::from_secs(5 * 60),
            max_fence_attempts: 10,
            compaction: Some(CompactionConfig::default()),
            retry: RetryPolicy::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReaderConfig {
    /// First delay before polling for a segment that does not exist yet.
    pub min_poll_delay: Duration,
    /// The polling delay doubles while the tail stays idle, up to this value.
    pub max_poll_delay: Duration,
    /// While waiting at the tail, the manifest is re-read at most this often to notice trims.
    pub manifest_refresh: Duration,
    pub retry: RetryPolicy,
}

impl Default for ReaderConfig {
    fn default() -> Self {
        ReaderConfig {
            min_poll_delay: Duration::from_millis(25),
            max_poll_delay: Duration::from_secs(1),
            manifest_refresh: Duration::from_secs(30),
            retry: RetryPolicy::default(),
        }
    }
}
