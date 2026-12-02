//! Deterministic simulation harness for Fencelog.
//!
//! A run drives writers and readers from `fencelog-core` against an in-memory store with random
//! latency, lost requests, lost responses, requests that time out and may still take effect
//! later, store outages, crashes and long pauses, while sweeps delete orphans. Everything derives
//! from one seed, so a failing seed replays exactly. Clients' observations are checked as they happen and
//! the stored log is checked at the end.

mod actor;
mod check;
mod rng;
mod store;
mod world;

pub use store::SimStore;

#[derive(Debug, Clone, Default)]
pub struct Report {
    pub seed: u64,
    pub claims: u64,
    pub fenced: u64,
    pub acked: u64,
    pub delivered: u64,
    pub conflicts: u64,
    pub segments_written: u64,
    pub segments_deleted: u64,
    pub chunks_written: u64,
    pub chunks_deleted: u64,
    /// Chunk writes that found the chunk already created.
    pub chunk_conflicts: u64,
    pub pauses: u64,
    pub timeouts: u64,
    pub outages: u64,
    pub contended: u64,
    pub trims_failed: u64,
    /// Sweeps that finished.
    pub sweeps: u64,
    /// Data segments and chunks that sweeps deleted below the collected bounds.
    pub orphans_swept: u64,
    pub trim_before: u64,
    pub log_end: u64,
    /// Data segments in the final log that do not count.
    pub stale_segments: u64,
}

/// Runs one simulation and returns the first violated invariant as an error.
pub fn run(seed: u64) -> Result<Report, String> {
    world::World::new(seed)
        .run()
        .map_err(|violation| format!("seed {seed}: {violation}"))
}
