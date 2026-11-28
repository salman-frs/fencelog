use crate::format::{SegmentHeader, SegmentId};

/// Gallops forward from `floor` and then bisects, reading one segment header per probe.
///
/// Segments at or after the trim segment exist without gaps, and the end offsets of their data
/// segments never decrease. Fence segments carry no reliable offset: a claim that was paused
/// across a trim may have derived its fence's offset from a log that no longer exists. Offset
/// searches therefore step over fences instead of comparing them.
#[derive(Debug)]
pub(crate) struct SegmentSearch {
    floor: SegmentId,
    goal: Goal,
    /// Highest probed segment known to come before the result.
    below: Option<SegmentHeader>,
    /// Lowest probed segment the result may be.
    above: Option<SegmentId>,
    step: u64,
    fences: Option<FenceRun>,
}

#[derive(Debug, Clone, Copy)]
enum Goal {
    Tail,
    Offset(u64),
}

/// Consecutive fences the search is stepping over.
#[derive(Debug, Clone, Copy)]
struct FenceRun {
    first: SegmentId,
    next: SegmentId,
}

#[derive(Debug)]
pub(crate) struct Found {
    pub(crate) segment: SegmentId,
    /// Header of the segment just before `segment`, unless `segment` is the floor. For an
    /// offset search it is always a data segment.
    pub(crate) previous: Option<SegmentHeader>,
}

impl SegmentSearch {
    /// Finds the first missing segment at or after `floor`.
    pub(crate) fn tail(floor: SegmentId) -> SegmentSearch {
        SegmentSearch::new(floor, Goal::Tail)
    }

    /// Finds where to start reading `offset`: every data segment before the result ends at or
    /// before `offset`, and only fences lie between the result and the first data segment
    /// that ends after it.
    pub(crate) fn offset(floor: SegmentId, offset: u64) -> SegmentSearch {
        SegmentSearch::new(floor, Goal::Offset(offset))
    }

    fn new(floor: SegmentId, goal: Goal) -> SegmentSearch {
        SegmentSearch {
            floor,
            goal,
            below: None,
            above: None,
            step: 1,
            fences: None,
        }
    }

    /// The next segment to probe, or `None` once the search has finished.
    pub(crate) fn probe(&self) -> Option<SegmentId> {
        if let Some(run) = self.fences {
            return Some(run.next);
        }
        let below = self.below_segment();
        match self.above {
            None => Some(SegmentId(below.saturating_add(self.step))),
            Some(above) if above.0 <= below + 1 => None,
            Some(above) => Some(SegmentId(below + (above.0 - below) / 2)),
        }
    }

    pub(crate) fn observe(&mut self, segment: SegmentId, header: Option<SegmentHeader>) {
        if let (Goal::Offset(_), Some(fence)) = (self.goal, &header)
            && fence.is_fence()
        {
            self.step_over_fence(segment);
            return;
        }
        let fences_from = self.fences.take().map(|run| run.first);
        let comes_before = match (self.goal, &header) {
            (_, None) => false,
            (Goal::Tail, Some(_)) => true,
            (Goal::Offset(offset), Some(data)) => data.end_offset() <= offset,
        };
        if comes_before {
            self.below = header;
            if self.above.is_none() {
                self.step = self.step.saturating_mul(2);
            }
        } else {
            self.above = Some(fences_from.unwrap_or(segment));
        }
    }

    pub(crate) fn found(&self) -> Option<Found> {
        if self.probe().is_some() {
            return None;
        }
        Some(Found {
            segment: self.above?,
            previous: self.below.clone(),
        })
    }

    fn step_over_fence(&mut self, fence: SegmentId) {
        let first = self.fences.map_or(fence, |run| run.first);
        let next = fence.next();
        if self.above == Some(next) {
            self.above = Some(first);
            self.fences = None;
        } else {
            self.fences = Some(FenceRun { first, next });
        }
    }

    fn below_segment(&self) -> u64 {
        match &self.below {
            Some(header) => header.segment.0,
            None => self.floor.0 - 1,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{LogId, WriterId};

    struct Lcg(u32);

    impl Lcg {
        fn below(&mut self, bound: u32) -> u32 {
            self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (self.0 >> 8) % bound.max(1)
        }
    }

    /// Builds a log from record counts. Fences get an arbitrary offset no higher than the true
    /// one, as a claim working from an outdated view of the log would write.
    fn log_with_counts(counts: &[u32], rng: &mut Lcg) -> Vec<SegmentHeader> {
        let mut end = 0;
        counts
            .iter()
            .enumerate()
            .map(|(index, &record_count)| {
                let first_offset = if record_count == 0 {
                    u64::from(rng.below(end as u32 + 1))
                } else {
                    end
                };
                end += u64::from(record_count);
                SegmentHeader {
                    log_id: LogId(1),
                    segment: SegmentId(index as u64 + 1),
                    epoch: 1,
                    writer_id: WriterId(1),
                    first_offset,
                    record_count,
                }
            })
            .collect()
    }

    fn run(log: &[SegmentHeader], mut search: SegmentSearch) -> (Found, usize) {
        let mut probes = 0;
        while let Some(segment) = search.probe() {
            probes += 1;
            search.observe(segment, log.get(segment.0 as usize - 1).cloned());
        }
        (search.found().unwrap(), probes)
    }

    fn check_offset_search(log: &[SegmentHeader], floor: SegmentId, offset: u64) {
        let (found, _) = run(log, SegmentSearch::offset(floor, offset));
        let slots = |from: SegmentId, to: SegmentId| {
            log.iter()
                .filter(move |h| h.segment >= from && h.segment < to)
        };
        let first_after = log
            .iter()
            .filter(|h| h.segment >= floor && !h.is_fence() && h.end_offset() > offset)
            .map(|h| h.segment)
            .next()
            .unwrap_or(SegmentId(log.len() as u64 + 1).max(floor));
        assert!(found.segment >= floor && found.segment <= first_after);
        assert!(slots(floor, found.segment).all(|h| h.is_fence() || h.end_offset() <= offset));
        assert!(slots(found.segment, first_after).all(SegmentHeader::is_fence));
        match &found.previous {
            Some(previous) => {
                assert_eq!(previous.segment.next(), found.segment);
                assert!(!previous.is_fence());
            }
            None => assert_eq!(found.segment, floor),
        }
    }

    #[test]
    fn offset_search_skips_fences_and_never_overshoots() {
        let mut rng = Lcg(0x9e37_79b9);
        for len in 0..14 {
            for _ in 0..40 {
                let counts: Vec<u32> = (0..len).map(|_| rng.below(3)).collect();
                let log = log_with_counts(&counts, &mut rng);
                let end = log.iter().map(SegmentHeader::end_offset).max().unwrap_or(0);
                for floor in 1..=len as u64 + 1 {
                    for offset in 0..=end + 1 {
                        check_offset_search(&log, SegmentId(floor), offset);
                    }
                }
            }
        }
    }

    #[test]
    fn tail_search_finds_the_first_missing_segment() {
        let mut rng = Lcg(7);
        for len in 0..40 {
            let counts: Vec<u32> = (0..len).map(|_| rng.below(3)).collect();
            let log = log_with_counts(&counts, &mut rng);
            for floor in 1..=len as u64 + 1 {
                let (found, _) = run(&log, SegmentSearch::tail(SegmentId(floor)));
                assert_eq!(found.segment, SegmentId(len as u64 + 1));
                let previous = found.previous.map(|h| h.segment);
                let expected = (len as u64 >= floor).then_some(SegmentId(len as u64));
                assert_eq!(previous, expected);
            }
        }
    }

    #[test]
    fn searching_a_long_log_takes_logarithmic_probes() {
        let log = log_with_counts(&vec![1; 100_000], &mut Lcg(1));
        let (found, probes) = run(&log, SegmentSearch::tail(SegmentId::FIRST));
        assert_eq!(found.segment, SegmentId(100_001));
        assert!(probes <= 40, "{probes} probes");
        let (found, probes) = run(&log, SegmentSearch::offset(SegmentId::FIRST, 77_777));
        assert_eq!(found.segment, SegmentId(77_778));
        assert!(probes <= 40, "{probes} probes");
    }
}
