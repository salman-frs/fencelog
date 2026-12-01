use crate::format::{ChunkHeader, ChunkId, Manifest, SegmentHeader, SegmentId};

/// A segment or chunk header, as a search sees it.
pub(crate) trait Probed: Clone {
    type Id: Copy + Eq;

    fn id(&self) -> Self::Id;
    fn first_offset(&self) -> u64;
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

    fn first_offset(&self) -> u64 {
        self.first_offset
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

    fn first_offset(&self) -> u64 {
        self.first_offset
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
///
/// An offset search stops at the first object it finds holding the offset. A guided offset
/// search also estimates which object that is, as if the records were spread evenly over the
/// objects around it, and probes there. An estimate that fails to halve the objects left is
/// followed by a gallop or bisection probe, so a guided search takes at most about twice the
/// probes of an unguided one.
#[derive(Debug)]
pub(crate) struct Search<H: Probed> {
    floor: u64,
    goal: Goal,
    /// Highest probed object known to come before the result.
    below: Option<H>,
    /// Lowest probed object the result may be.
    above: Option<u64>,
    /// Offset of the first record from `above` on, if known.
    above_offset: Option<u64>,
    step: u64,
    empties: Option<EmptyRun>,
    /// Where estimates extrapolate from. An unguided search has none.
    anchor: Option<Anchor>,
    /// The next probe may follow the estimate.
    trust_estimate: bool,
}

#[derive(Debug, Clone, Copy)]
enum Goal {
    Tail,
    Offset(u64),
}

/// An object and the offset of its first record. It starts as the floor and roughly its offset,
/// and moves to the first object with records that the search finds before the result.
#[derive(Debug, Clone, Copy)]
struct Anchor {
    object: u64,
    offset: u64,
}

/// Consecutive empty objects the search is stepping over.
#[derive(Debug, Clone, Copy)]
struct EmptyRun {
    first: u64,
    next: u64,
}

/// The objects a search has left, as numbers.
#[derive(Debug, Clone, Copy)]
struct Bounds {
    below: u64,
    above: Option<u64>,
    step: u64,
}

#[derive(Debug)]
pub(crate) struct Found<H: Probed> {
    pub(crate) at: H::Id,
    /// For an offset search, the offset of the first record from `at` on, if known.
    pub(crate) first_offset: Option<u64>,
}

impl Search<SegmentHeader> {
    /// Guided search for where to start reading `offset` from the segments of `manifest`.
    pub(crate) fn segments(manifest: &Manifest, offset: u64) -> Search<SegmentHeader> {
        Search::offset(manifest.segment_floor, offset).guided(manifest.segments_from())
    }
}

impl Search<ChunkHeader> {
    /// Guided search for where to start reading `offset` from the live chunks of `manifest`.
    /// The result is `next_chunk` if no live chunk holds it.
    pub(crate) fn chunks(manifest: &Manifest, offset: u64) -> Search<ChunkHeader> {
        Search::offset(manifest.chunk_floor, offset)
            .bounded(manifest.next_chunk, manifest.compacted_before)
            .guided(manifest.trim_before)
    }
}

impl<H: Probed> Search<H>
where
    H::Id: Numbered,
{
    /// Finds the first missing object at or after `floor`.
    pub(crate) fn tail(floor: H::Id) -> Search<H> {
        Search::new(floor, Goal::Tail)
    }

    /// Finds where to start reading `offset`: every object before the result ends at or before
    /// `offset` or is empty, and only empty objects lie between the result and the first object
    /// that ends after it.
    pub(crate) fn offset(floor: H::Id, offset: u64) -> Search<H> {
        Search::new(floor, Goal::Offset(offset))
    }

    fn new(floor: H::Id, goal: Goal) -> Search<H> {
        Search {
            floor: floor.number(),
            goal,
            below: None,
            above: None,
            above_offset: None,
            step: 1,
            empties: None,
            anchor: None,
            trust_estimate: true,
        }
    }

    /// Limits the search to objects that exist from the floor up to `ceiling`, whose records
    /// end at `ceiling_offset`. The result is `ceiling` if they all end at or before the offset.
    fn bounded(self, ceiling: H::Id, ceiling_offset: u64) -> Search<H> {
        Search {
            above: Some(ceiling.number()),
            above_offset: Some(ceiling_offset),
            ..self
        }
    }

    /// Guides the search by estimates, given roughly the offset of the first record from the
    /// floor on. The estimates never affect the result.
    fn guided(self, floor_offset: u64) -> Search<H> {
        let anchor = Anchor {
            object: self.floor,
            offset: floor_offset,
        };
        Search {
            anchor: Some(anchor),
            ..self
        }
    }

    /// The next object to probe, or `None` once the search has finished.
    pub(crate) fn probe(&self) -> Option<H::Id> {
        if let Some(run) = self.empties {
            return Some(H::Id::numbered(run.next));
        }
        if self.finished() {
            return None;
        }
        let estimate = self.trust_estimate.then(|| self.estimate()).flatten();
        Some(H::Id::numbered(
            estimate.unwrap_or_else(|| self.gallop_or_bisect()),
        ))
    }

    pub(crate) fn observe(&mut self, id: H::Id, header: Option<H>) {
        let before = self.bounds();
        let number = id.number();
        match (self.goal, header) {
            (Goal::Offset(_), Some(empty)) if empty.is_empty() => self.step_over_empty(number),
            (_, header) => self.place(number, header),
        }
        if self.empties.is_none() {
            self.trust_estimate = !self.trust_estimate || before.halved_by(self.bounds());
        }
    }

    pub(crate) fn found(&self) -> Option<Found<H>> {
        if self.probe().is_some() {
            return None;
        }
        let at = self.above?;
        let first_offset = if self.holds_offset() {
            self.above_offset
        } else {
            self.below.as_ref().map(H::end_offset)
        };
        Some(Found {
            at: H::Id::numbered(at),
            first_offset,
        })
    }

    fn finished(&self) -> bool {
        match self.above {
            Some(above) => above <= self.below_number() + 1 || self.holds_offset(),
            None => false,
        }
    }

    /// Whether `above` is known to be where reading the offset starts.
    fn holds_offset(&self) -> bool {
        match (self.goal, self.above_offset) {
            (Goal::Offset(offset), Some(above_offset)) => above_offset <= offset,
            _ => false,
        }
    }

    fn place(&mut self, number: u64, header: Option<H>) {
        let empties_from = self.empties.take().map(|run| run.first);
        let comes_before = match (self.goal, &header) {
            (_, None) => false,
            (Goal::Tail, Some(_)) => true,
            (Goal::Offset(offset), Some(header)) => header.end_offset() <= offset,
        };
        if comes_before {
            if let (Some(anchor), None, Some(header)) = (&mut self.anchor, &self.below, &header) {
                *anchor = Anchor {
                    object: number,
                    offset: header.first_offset(),
                };
            }
            self.below = header;
            self.step = self.step.saturating_mul(2);
        } else {
            self.above = Some(empties_from.unwrap_or(number));
            self.above_offset = header.map(|header| header.first_offset());
        }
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

    /// Bisects, but keeps galloping below a missing object while that probes lower: an estimate
    /// may have overshot the tail by far.
    fn gallop_or_bisect(&self) -> u64 {
        let below = self.below_number();
        let gallop = below.saturating_add(self.step);
        match (self.above, self.above_offset) {
            (None, _) => gallop,
            (Some(above), None) => gallop.min(below + (above - below) / 2),
            (Some(above), Some(_)) => below + (above - below) / 2,
        }
    }

    /// The object left that would hold the offset if the records were spread evenly. If the
    /// offset lies past the objects left, as the end of the log does, it aims at the record
    /// before the offset instead.
    fn estimate(&self) -> Option<u64> {
        let Goal::Offset(offset) = self.goal else {
            return None;
        };
        let is_left = |object: &u64| self.above.is_none_or(|above| *object < above);
        [offset, offset.saturating_sub(1)]
            .into_iter()
            .filter_map(|record| self.spread(record))
            .find(is_left)
    }

    /// The object that would hold `record` if the records were spread evenly between the
    /// nearest offsets the search knows. Past the last known offset, it extrapolates from the
    /// anchor.
    fn spread(&self, record: u64) -> Option<u64> {
        let anchor = self.anchor?;
        let low = self.below_number() + 1;
        let low_offset = self.below.as_ref().map_or(anchor.offset, H::end_offset);
        let (objects, records) = match (self.above, self.above_offset) {
            (Some(above), Some(above_offset)) => {
                (above - low, above_offset.checked_sub(low_offset)?)
            }
            _ => (low - anchor.object, low_offset.checked_sub(anchor.offset)?),
        };
        if records == 0 {
            return None;
        }
        let records_ahead = record.saturating_sub(low_offset);
        let ahead = u128::from(records_ahead) * u128::from(objects) / u128::from(records);
        low.checked_add(u64::try_from(ahead).ok()?)
    }

    fn bounds(&self) -> Bounds {
        Bounds {
            below: self.below_number(),
            above: self.above,
            step: self.step,
        }
    }

    fn below_number(&self) -> u64 {
        match &self.below {
            Some(header) => header.id().number(),
            None => self.floor - 1,
        }
    }
}

impl Bounds {
    /// Whether `after` holds at most half the objects these bounds held, or reached at least as
    /// far as galloping would have.
    fn halved_by(self, after: Bounds) -> bool {
        match (self.above, after.above) {
            (Some(above), Some(after_above)) => {
                after_above - after.below - 1 <= (above - self.below - 1) / 2
            }
            (None, Some(_)) => true,
            (_, None) => after.below - self.below >= self.step,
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
                    depends_on: 0,
                }
            })
            .collect()
    }

    fn log_end(log: &[SegmentHeader]) -> u64 {
        log.iter().map(SegmentHeader::end_offset).max().unwrap_or(0)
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

    fn check_offset_search(
        log: &[SegmentHeader],
        found: &Found<SegmentHeader>,
        floor: u64,
        offset: u64,
    ) {
        let floor = SegmentId(floor);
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
        let data_from_at = slots(found.at, SegmentId(u64::MAX)).find(|h| !h.is_fence());
        let data_before_at = slots(floor, found.at).rfind(|h| !h.is_fence());
        let expected_first = match (data_from_at, data_before_at) {
            (Some(data), _) => Some(data.first_offset),
            (None, Some(data)) => Some(data.end_offset()),
            (None, None) => Some(log_end(log)),
        };
        match found.first_offset {
            Some(first_offset) => assert_eq!(Some(first_offset), expected_first),
            None => assert_eq!(found.at, floor),
        }
    }

    /// Unguided searches, and guided ones with both accurate and arbitrary floor offsets, which
    /// may only change how many probes a search takes.
    fn searches(
        floor: u64,
        offset: u64,
        rng: &mut Lcg,
        log: &[SegmentHeader],
    ) -> Vec<Search<SegmentHeader>> {
        let floor_offset = log
            .iter()
            .find(|h| h.segment.0 >= floor && !h.is_fence())
            .map_or(log_end(log), |h| h.first_offset);
        let arbitrary_offset = u64::from(rng.below(log_end(log) as u32 + 2));
        let unguided = || Search::offset(SegmentId(floor), offset);
        vec![
            unguided(),
            unguided().guided(floor_offset),
            unguided().guided(arbitrary_offset),
        ]
    }

    #[test]
    fn offset_search_skips_fences_and_never_overshoots() {
        let mut rng = Lcg(0x9e37_79b9);
        for len in 0..14 {
            for _ in 0..40 {
                let counts: Vec<u32> = (0..len).map(|_| rng.below(3)).collect();
                let log = log_with_counts(&counts, &mut rng);
                for floor in 1..=len as u64 + 1 {
                    for offset in 0..=log_end(&log) + 1 {
                        for search in searches(floor, offset, &mut rng, &log) {
                            let (found, _) = run(&log, search);
                            check_offset_search(&log, &found, floor, offset);
                        }
                    }
                }
            }
        }
    }

    /// Data segments that do not count start past the end of the log before them, as the writes
    /// that follow a lost slot do. Searches may stop early at them but never pass the segment
    /// that holds the offset.
    #[test]
    fn segments_that_do_not_count_never_lead_a_search_past_the_offset() {
        let mut rng = Lcg(0x2545_f491);
        for len in 0..14 {
            for _ in 0..40 {
                let mut log = log_with_counts(&vec![0; len], &mut rng);
                let mut counts = vec![false; len];
                let mut end = 0;
                for (header, counted) in log.iter_mut().zip(&mut counts) {
                    header.record_count = rng.below(3);
                    match rng.below(4) {
                        _ if header.record_count == 0 => header.first_offset = end,
                        0 => header.first_offset = end + 1 + u64::from(rng.below(3)),
                        _ => {
                            header.first_offset = end;
                            end = header.end_offset();
                            *counted = true;
                        }
                    }
                }
                for offset in 0..=end + 1 {
                    let holder = (0..len)
                        .find(|&i| counts[i] && log[i].end_offset() > offset)
                        .unwrap_or(len);
                    for search in searches(1, offset, &mut rng, &log) {
                        let (found, _) = run(&log, search);
                        let at = found.at.0 as usize - 1;
                        assert!(at <= holder, "passed the holder of {offset} in {log:?}");
                        assert!((0..at).all(|i| !counts[i] || log[i].end_offset() <= offset));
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
                for floor in 1..=len as u64 + 1 {
                    for offset in 0..=log_end(&log) + 1 {
                        for search in searches(floor, offset, &mut rng, &log) {
                            let mut bounded = search.bounded(ceiling, log_end(&log));
                            while let Some(segment) = bounded.probe() {
                                assert!(segment < ceiling, "probed {segment} of {len}");
                                bounded.observe(segment, log.get(segment.0 as usize - 1).cloned());
                            }
                            check_offset_search(&log, &bounded.found().unwrap(), floor, offset);
                        }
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

    #[test]
    fn guided_search_of_an_evenly_filled_log_takes_a_few_probes() {
        let log = log_with_counts(&vec![100; 1 << 20], &mut Lcg(1));
        let end = log_end(&log);
        for offset in [0, 1, 99, 100, 12_345_678, end - 1, end] {
            let guided = || Search::offset(SegmentId::FIRST, offset).guided(0);
            let (found, probes) = run(&log, guided());
            check_offset_search(&log, &found, 1, offset);
            assert!(probes <= 3, "{probes} probes for {offset}");
            if offset < end {
                let (found, probes) = run(&log, guided().bounded(SegmentId((1 << 20) + 1), end));
                check_offset_search(&log, &found, 1, offset);
                assert!(probes <= 2, "{probes} bounded probes for {offset}");
            }
        }
    }

    #[test]
    fn guided_search_takes_at_most_twice_the_probes_of_an_unguided_one() {
        let mut rng = Lcg(11);
        let mut uneven = |_| match rng.below(10) {
            0 => 0,
            1 => 1_000,
            _ => 1 + rng.below(20),
        };
        let shapes: [Vec<u32>; 3] = [
            (0..4096).map(&mut uneven).collect(),
            (0..4096)
                .map(|i| if i < 2048 { 1_000 } else { 1 })
                .collect(),
            (0..4096).map(|i| 1 + i).collect(),
        ];
        let mut rng = Lcg(12);
        for counts in shapes {
            let log = log_with_counts(&counts, &mut rng);
            let end = log_end(&log);
            let most_probes = |search: &dyn Fn(u64) -> Search<SegmentHeader>, offsets: &[u64]| {
                offsets
                    .iter()
                    .map(|&offset| run(&log, search(offset)).1)
                    .max()
                    .unwrap()
            };
            let inside: Vec<u64> = (0..256).map(|k| end / 256 * k).collect();
            let anywhere: Vec<u64> = inside
                .iter()
                .copied()
                .chain([end, end + 1, u64::MAX])
                .collect();
            let unguided = |offset| Search::offset(SegmentId::FIRST, offset);
            let guided = |offset| unguided(offset).guided(0);
            let bounded = |offset| unguided(offset).bounded(SegmentId(4097), end);
            let bounded_guided = |offset| bounded(offset).guided(0);
            assert!(most_probes(&guided, &anywhere) <= 2 * most_probes(&unguided, &anywhere));
            assert!(most_probes(&bounded_guided, &inside) <= 2 * most_probes(&bounded, &inside));
        }
    }
}
