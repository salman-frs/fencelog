//! Which data segments count as part of the log.
//!
//! A writer may keep several segment writes in flight. A segment written while earlier writes
//! were in flight records how many of the slots right before it those were, in `depends_on`. It
//! counts only if each of those slots holds a data segment of the same writer, and slots below
//! the segment floor count as such. Otherwise one of the earlier writes lost its slot, and the
//! segment is stale: its records come again in later segments, or the writer was fenced.

use std::collections::BTreeMap;

use crate::format::{SegmentHeader, SegmentId, WriterId};

/// The data segments of one writer right before a slot, as far as later segments depend on them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Run {
    /// The slot is the segment floor. Any segment may depend on the slots below it.
    Floor,
    /// `len` data segments of `writer` precede the slot, or `u64::MAX` if they reach the floor.
    Of { writer: WriterId, len: u64 },
    /// A fence or a missing slot precedes the slot.
    Cut,
}

impl Run {
    pub(crate) fn counts(self, header: &SegmentHeader) -> bool {
        if header.is_fence() {
            return false;
        }
        let depends_on = u64::from(header.depends_on);
        depends_on == 0
            || match self {
                Run::Floor => true,
                Run::Of { writer, len } => writer == header.writer_id && len >= depends_on,
                Run::Cut => false,
            }
    }

    /// The run after a slot that holds `header`, or nothing if `None`.
    pub(crate) fn after(self, header: Option<&SegmentHeader>) -> Run {
        let Some(header) = header.filter(|header| !header.is_fence()) else {
            return Run::Cut;
        };
        match self {
            Run::Floor => Run::Of {
                writer: header.writer_id,
                len: u64::MAX,
            },
            Run::Of { writer, len } if writer == header.writer_id => Run::Of {
                writer,
                len: len.saturating_add(1),
            },
            _ => Run::Of {
                writer: header.writer_id,
                len: 1,
            },
        }
    }
}

/// A slot that must be known before a segment's run can be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gap {
    Unread(SegmentId),
    /// The slot is empty, so the outcome of the write that the segment depends on is open.
    Missing(SegmentId),
}

/// Segment headers read so far, by slot. `None` marks a slot found empty.
#[derive(Debug, Default)]
pub(crate) struct Headers(BTreeMap<SegmentId, Option<SegmentHeader>>);

impl Headers {
    pub(crate) fn insert(&mut self, segment: SegmentId, header: Option<SegmentHeader>) {
        self.0.insert(segment, header);
    }

    pub(crate) fn get(&self, segment: SegmentId) -> Option<Option<&SegmentHeader>> {
        self.0.get(&segment).map(Option::as_ref)
    }

    /// The run right before `header`'s slot. Runs that start before the slots it depends on
    /// make no difference to it or to any later segment that counts.
    pub(crate) fn run_before(&self, header: &SegmentHeader, floor: SegmentId) -> Result<Run, Gap> {
        let slot = header.segment;
        let window_start = slot.0 - u64::from(header.depends_on);
        let (mut run, from) = if window_start < floor.0 {
            (Run::Floor, floor.0)
        } else {
            (Run::Cut, window_start)
        };
        for number in from..slot.0 {
            let segment = SegmentId(number);
            match self.get(segment) {
                None => return Err(Gap::Unread(segment)),
                Some(None) => return Err(Gap::Missing(segment)),
                Some(found) => run = run.after(found),
            }
        }
        Ok(run)
    }
}

/// Finds the segment that counts and holds `offset`, reading headers forward from where a
/// search for the offset ended.
pub(crate) struct HolderScan {
    offset: u64,
    floor: SegmentId,
    cursor: SegmentId,
    /// Unknown until the scan has read the slots the first segment depends on.
    run: Option<Run>,
    headers: Headers,
}

pub(crate) enum Scan {
    Read(SegmentId),
    Found(SegmentHeader),
}

impl HolderScan {
    pub(crate) fn new(offset: u64, floor: SegmentId, start: SegmentId) -> HolderScan {
        HolderScan {
            offset,
            floor,
            cursor: start,
            run: (start == floor).then_some(Run::Floor),
            headers: Headers::default(),
        }
    }

    pub(crate) fn observe(&mut self, segment: SegmentId, header: Option<SegmentHeader>) {
        self.headers.insert(segment, header);
    }

    pub(crate) fn next(&mut self) -> Result<Scan, Gap> {
        loop {
            let header = match self.headers.get(self.cursor) {
                None => return Ok(Scan::Read(self.cursor)),
                Some(None) => return Err(Gap::Missing(self.cursor)),
                Some(Some(header)) => header.clone(),
            };
            let run = match self.run {
                Some(run) => run,
                None => match self.headers.run_before(&header, self.floor) {
                    Ok(run) => run,
                    Err(Gap::Unread(segment)) => return Ok(Scan::Read(segment)),
                    Err(gap) => return Err(gap),
                },
            };
            if run.counts(&header) && header.end_offset() > self.offset {
                return Ok(Scan::Found(header));
            }
            self.run = Some(run.after(Some(&header)));
            self.cursor = self.cursor.next();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::LogId;

    fn segment(slot: u64, writer: u128, record_count: u32, depends_on: u32) -> SegmentHeader {
        SegmentHeader {
            log_id: LogId(1),
            segment: SegmentId(slot),
            epoch: 1,
            writer_id: WriterId(writer),
            first_offset: 0,
            record_count,
            depends_on,
        }
    }

    fn headers(segments: &[SegmentHeader]) -> Headers {
        let mut headers = Headers::default();
        for header in segments {
            headers.insert(header.segment, Some(header.clone()));
        }
        headers
    }

    fn counts(headers: &Headers, slot: u64, floor: u64) -> Result<bool, Gap> {
        let header = headers.get(SegmentId(slot)).unwrap().unwrap();
        let run = headers.run_before(header, SegmentId(floor))?;
        Ok(run.counts(header))
    }

    #[test]
    fn segments_after_a_lost_slot_do_not_count_until_the_writer_starts_over() {
        let log = headers(&[
            segment(1, 1, 1, 0),
            segment(2, 1, 1, 1),
            segment(3, 9, 0, 0),
            segment(4, 1, 1, 2),
            segment(5, 1, 1, 3),
            segment(6, 1, 1, 0),
            segment(7, 1, 1, 1),
        ]);
        let counted: Vec<bool> = (1..=7).map(|slot| counts(&log, slot, 1).unwrap()).collect();
        assert_eq!(counted, [true, true, false, false, false, true, true]);
    }

    #[test]
    fn another_writers_segment_breaks_the_run() {
        let log = headers(&[segment(1, 2, 1, 0), segment(2, 1, 1, 1)]);
        assert_eq!(counts(&log, 2, 1), Ok(false));
    }

    #[test]
    fn slots_below_the_floor_count_for_any_writer() {
        let log = headers(&[segment(5, 1, 1, 3), segment(6, 1, 1, 4)]);
        assert_eq!(counts(&log, 5, 5), Ok(true));
        assert_eq!(counts(&log, 6, 5), Ok(true));
        assert_eq!(counts(&log, 6, 4), Err(Gap::Unread(SegmentId(4))));
    }

    #[test]
    fn an_empty_slot_leaves_the_segment_open() {
        let mut log = headers(&[segment(1, 1, 1, 0), segment(3, 1, 1, 2)]);
        log.insert(SegmentId(2), None);
        assert_eq!(counts(&log, 3, 1), Err(Gap::Missing(SegmentId(2))));
    }

    #[test]
    fn holder_scan_steps_over_stale_segments() {
        let mut log = [
            segment(1, 1, 2, 0),
            segment(2, 9, 0, 0),
            segment(3, 1, 3, 1),
            segment(4, 1, 2, 0),
        ];
        log[2].first_offset = 4;
        log[3].first_offset = 2;
        let mut scan = HolderScan::new(3, SegmentId(1), SegmentId(3));
        let found = loop {
            match scan.next().unwrap() {
                Scan::Read(slot) => {
                    let header = log.get(slot.0 as usize - 1).cloned();
                    scan.observe(slot, header);
                }
                Scan::Found(header) => break header,
            }
        };
        assert_eq!(found.segment, SegmentId(4));
    }

    #[test]
    fn sequential_runs_agree_with_window_checks() {
        let log = [
            segment(1, 1, 1, 0),
            segment(2, 1, 1, 1),
            segment(3, 9, 0, 0),
            segment(4, 1, 1, 1),
            segment(5, 2, 1, 0),
            segment(6, 2, 1, 1),
            segment(7, 1, 1, 3),
            segment(8, 2, 1, 2),
        ];
        let cache = headers(&log);
        let mut run = Run::Floor;
        for header in &log {
            let window = cache.run_before(header, SegmentId(1)).unwrap();
            assert_eq!(run.counts(header), window.counts(header), "{header:?}");
            run = run.after(Some(header));
        }
    }
}
