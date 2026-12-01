//! `FENCELOG_SIM_SEEDS` sets how many seeds run, starting at `FENCELOG_SIM_FIRST_SEED`.
//! Replay a failure with `FENCELOG_SIM_FIRST_SEED=<seed> FENCELOG_SIM_SEEDS=1`.

use std::thread;

use fencelog_sim::Report;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| {
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} must be a number"))
    })
}

#[test]
fn random_runs_keep_every_invariant() {
    let first = env_u64("FENCELOG_SIM_FIRST_SEED", 0);
    let count = env_u64("FENCELOG_SIM_SEEDS", 256);
    let threads = thread::available_parallelism().map_or(1, |n| n.get() as u64);

    let reports: Vec<Report> = thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|worker| {
                scope.spawn(move || {
                    (first + worker..first + count)
                        .step_by(threads as usize)
                        .map(|seed| {
                            fencelog_sim::run(seed).unwrap_or_else(|failure| panic!("{failure}"))
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });

    let total = |field: fn(&Report) -> u64| reports.iter().map(field).sum::<u64>();
    let acked = total(|r| r.acked);
    let fenced = total(|r| r.fenced);
    let deleted = total(|r| r.segments_deleted);
    let delivered = total(|r| r.delivered);
    let chunks = total(|r| r.chunks_written);
    println!(
        "{} seeds: {acked} acked, {delivered} delivered, {} claims, {fenced} fenced, {} contended, {} segments, {deleted} deleted, {chunks} chunks, {} chunks deleted, {} chunk conflicts, {} conflicts, {} timeouts, {} outages, {} failed trims, {} stale segments, {} sweeps, {} orphans swept",
        reports.len(),
        total(|r| r.claims),
        total(|r| r.contended),
        total(|r| r.segments_written),
        total(|r| r.chunks_deleted),
        total(|r| r.chunk_conflicts),
        total(|r| r.conflicts),
        total(|r| r.timeouts),
        total(|r| r.outages),
        total(|r| r.trims_failed),
        total(|r| r.stale_segments),
        total(|r| r.sweeps),
        total(|r| r.orphans_swept),
    );
    if count >= 32 {
        assert!(
            acked > 0
                && delivered > 0
                && fenced > 0
                && deleted > 0
                && chunks > 0
                && total(|r| r.chunks_deleted) > 0
                && total(|r| r.chunk_conflicts) > 0
                && total(|r| r.timeouts) > 0
                && total(|r| r.contended) > 0
                && total(|r| r.stale_segments) > 0
                && total(|r| r.sweeps) > 0,
            "runs exercised too little"
        );
    }
    // An orphan needs a late write that lands after its slot was deleted, which few seeds produce.
    if count >= 1000 {
        assert!(
            total(|r| r.orphans_swept) > 0,
            "no run left an orphan to sweep"
        );
    }
}
