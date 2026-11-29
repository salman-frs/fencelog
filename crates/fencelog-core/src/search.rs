use crate::format::{ChunkHeader, ChunkId, SegmentHeader, SegmentId};

/// A segment or chunk header, as a search sees it.
pub(crate) trait Probed: Clone {
    type Id: Copy + Eq;

    fn id(&self) -> Self::Id;
    fn end_offset(&self) -> u64;
    /// Holds no records. Its offset may not be reliable, so offset searches step over it.
    fn is_empty(&self) -> bool;
}

/// Numbers of segments and chunks, which have no gaps from the floor of a search.
pub(crate) trait Numbered: Copy + Eq {
    fn number(self) -> u64;
    fn numbered(number: u64) -> Self;
}

impl Probed for SegmentHeader {
    type Id = SegmentId;

    fn id(&self) -> SegmentId {
        self.segment
    }

    fn end_offset(&self) -> u64 {
        SegmentHeader::end_offset(self)
    }

    fn is_empty(&self) -> bool {
        self.is_fence()
    }
}

impl Probed for ChunkHeader {
    type Id = ChunkId;

    fn id(&self) -> ChunkId {
        self.chunk
    }

    fn end_offset(&self) -> u64 {
        ChunkHeader::end_offset(self)
    }

    fn is_empty(&self) -> bool {
        self.record_count == 0
    }
}

impl Numbered for SegmentId {
    fn number(self) -> u64 {
        self.0
    }

    fn numbered(number: u64) -> SegmentId {
        SegmentId(number)
    }
}

impl Numbered for ChunkId {
    fn number(self) -> u64 {
        self.0
    }

    fn numbered(number: u64) -> ChunkId {
        ChunkId(number)
    }
}

/// Gallops forward from `floor` and then bisects, reading one header per probe.
///
/// Objects at or after the floor exist without gaps, and the end offsets of those holding
/// records never decrease. Fence segments carry no reliable offset: a claim that was paused
/// across a trim may have derived its fence's offset from a log that no longer exists. Offset
/// searches therefore step over empty objects instead of comparing them.
#[derive(Debug)]
pub(crate) struct Search<H: Probed> {
    floor: u64,
    goal: Goal,
    /// Highest probed object known to come before the result.
    below: Option<H>,
    /// Lowest probed object the result may be.
    above: Option<u64>,
    step: u64,
    empties: Option<EmptyRun>,
}

#[derive(Debug, Clone, Copy)]
enum Goal {
    Tail,
    Offset(u64),
}

/// Consecutive empty objects the search is stepping over.
#[derive(Debug, Clone, Copy)]
struct EmptyRun {
    first: u64,
    next: u64,
}

#[derive(Debug)]
pub(crate) struct Found<H: Probed> {
    pub(crate) at: H::Id,
    /// Header of the object just before `at`, unless `at` is the floor. For an offset search it
    /// always holds records.
    pub(crate) previous: Option<H>,
}

impl<H: Probed> Search<H>
where
    H::Id: Numbered,
{
    /// Finds the first missing object at or after `floor`.
    pub(crate) fn tail(floor: H::Id) -> Search<H> {
        Search::new(floor, Goal::Tail, None)
    }

    /// Finds where to start reading `offset`: every object before the result ends at or before
    /// `offset` or is empty, and only empty objects lie between the result and the first object
    /// that ends after it.
    pub(crate) fn offset(floor: H::Id, offset: u64) -> Search<H> {
        Search::new(floor, Goal::Offset(offset), None)
    }

    /// Like [`Search::offset`], for objects that exist from `floor` up to `ceiling`. The result is
    /// `ceiling` if they all end at or before `offset`.
    pub(crate) fn offset_below(floor: H::Id, ceiling: H::Id, offset: u64) -> Search<H> {
        Search::new(floor, Goal::Offset(offset), Some(ceiling.number()))
    }

    fn new(floor: H::Id, goal: Goal, above: Option<u64>) -> Search<H> {
        Search {
            floor: floor.number(),
            goal,
            below: None,
            above,
            step: 1,
            empties: None,
        }
    }

    /// The next object to probe, or `None` once the search has finished.
    pub(crate) fn probe(&self) -> Option<H::Id> {
        if let Some(run) = self.empties {
            return Some(H::Id::numbered(run.next));
        }
        let below = self.below_number();
        let next = match self.above {
            None => below.saturating_add(self.step),
            Some(above) if above <= below + 1 => return None,
            Some(above) => below + (above - below) / 2,
        };
        Some(H::Id::numbered(next))
    }

    pub(crate) fn observe(&mut self, id: H::Id, header: Option<H>) {
        let number = id.number();
        if let (Goal::Offset(_), Some(empty)) = (self.goal, &header)
            && empty.is_empty()
        {
            self.step_over_empty(number);
            return;
        }
        let empties_from = self.empties.take().map(|run| run.first);
        let comes_before = match (self.goal, &header) {
            (_, None) => false,
            (Goal::Tail, Some(_)) => true,
            (Goal::Offset(offset), Some(header)) => header.end_offset() <= offset,
        };
        if comes_before {
            self.below = header;
            if self.above.is_none() {
                self.step = self.step.saturating_mul(2);
            }
        } else {
            self.above = Some(empties_from.unwrap_or(number));
        }
    }

    pub(crate) fn found(&self) -> Option<Found<H>> {
        if self.probe().is_some() {
            return None;
        }
        Some(Found {
            at: H::Id::numbered(self.above?),
            previous: self.below.clone(),
        })
    }

    fn step_over_empty(&mut self, number: u64) {
        let first = self.empties.map_or(number, |run| run.first);
        let next = number + 1;
        if self.above == Some(next) {
            self.above = Some(first);
            self.empties = None;
        } else {
            self.empties = Some(EmptyRun { first, next });
        }
    }

    fn below_number(&self) -> u64 {
        match &self.below {
            Some(header) => header.id().number(),
            None => self.floor - 1,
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

    fn run(
        log: &[SegmentHeader],
        mut search: Search<SegmentHeader>,
    ) -> (Found<SegmentHeader>, usize) {
        let mut probes = 0;
        while let Some(segment) = search.probe() {
            probes += 1;
            search.observe(segment, log.get(segment.0 as usize - 1).cloned());
        }
        (search.found().unwrap(), probes)
    }

    fn check_offset_search(log: &[SegmentHeader], floor: SegmentId, offset: u64) {
        let (found, _) = run(log, Search::offset(floor, offset));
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
        assert!(found.at >= floor && found.at <= first_after);
        assert!(slots(floor, found.at).all(|h| h.is_fence() || h.end_offset() <= offset));
        assert!(slots(found.at, first_after).all(SegmentHeader::is_fence));
        match &found.previous {
            Some(previous) => {
                assert_eq!(previous.segment.next(), found.at);
                assert!(!previous.is_fence());
            }
            None => assert_eq!(found.at, floor),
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
    fn bounded_offset_search_stays_below_its_ceiling() {
        let mut rng = Lcg(0x5bd1_e995);
        for len in 0..14 {
            for _ in 0..40 {
                let counts: Vec<u32> = (0..len).map(|_| rng.below(3)).collect();
                let log = log_with_counts(&counts, &mut rng);
                let ceiling = SegmentId(len as u64 + 1);
                let end = log.iter().map(SegmentHeader::end_offset).max().unwrap_or(0);
                for floor in 1..=len as u64 + 1 {
                    for offset in 0..=end + 1 {
                        let floor = SegmentId(floor);
                        let mut bounded =
                            Search::<SegmentHeader>::offset_below(floor, ceiling, offset);
                        while let Some(segment) = bounded.probe() {
                            assert!(segment < ceiling, "probed {segment} of {len}");
                            bounded.observe(segment, log.get(segment.0 as usize - 1).cloned());
                        }
                        let bounded = bounded.found().unwrap();
                        let (unbounded, _) = run(&log, Search::offset(floor, offset));
                        assert_eq!(bounded.at, unbounded.at);
                        assert_eq!(bounded.previous, unbounded.previous);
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
                let (found, _) = run(&log, Search::tail(SegmentId(floor)));
                assert_eq!(found.at, SegmentId(len as u64 + 1));
                let previous = found.previous.map(|h| h.segment);
                let expected = (len as u64 >= floor).then_some(SegmentId(len as u64));
                assert_eq!(previous, expected);
            }
        }
    }

    #[test]
    fn searching_a_long_log_takes_logarithmic_probes() {
        let log = log_with_counts(&vec![1; 100_000], &mut Lcg(1));
        let (found, probes) = run(&log, Search::tail(SegmentId::FIRST));
        assert_eq!(found.at, SegmentId(100_001));
        assert!(probes <= 40, "{probes} probes");
        let (found, probes) = run(&log, Search::offset(SegmentId::FIRST, 77_777));
        assert_eq!(found.at, SegmentId(77_778));
        assert!(probes <= 40, "{probes} probes");
    }
}
