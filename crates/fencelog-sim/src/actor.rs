use std::collections::VecDeque;
use std::time::Duration;

use bytes::Bytes;
use fencelog_core::{
    Claim, Error, IoId, IoResult, Reader, Record, Request, Sweep, Swept, Writer, WriterEvent,
    WriterId,
};

/// One simulated process running a protocol state machine.
pub(crate) struct Actor {
    pub(crate) name: String,
    /// Identity of a writer's claim.
    pub(crate) writer_id: Option<WriterId>,
    pub(crate) machine: Machine,
    pub(crate) paused_until: Duration,
    /// Deadline of the timer currently scheduled for this actor.
    pub(crate) timer_at: Option<Duration>,
    /// Appends waiting for durability, in offset order.
    pending: VecDeque<(u64, Bytes)>,
    appended: u64,
    /// Offset a reader must deliver next.
    pub(crate) expected_offset: u64,
}

pub(crate) enum Machine {
    Claiming(Box<Claim>),
    Writing(Box<Writer>),
    Reading(Box<Reader>),
    Sweeping(Box<Sweep>),
    Gone,
}

pub(crate) enum Observation {
    Claimed,
    ClaimFailed(Error),
    Acked { offset: u64, payload: Bytes },
    TrimFailed,
    WriterStopped { error: Error, epoch: u64 },
    Delivered(Record),
    ReaderStopped(Error),
    SweepEnded(Result<Swept, Error>),
}

impl Actor {
    pub(crate) fn claiming(name: String, writer_id: WriterId, claim: Claim) -> Actor {
        Actor {
            writer_id: Some(writer_id),
            ..Actor::new(name, Machine::Claiming(Box::new(claim)), 0)
        }
    }

    pub(crate) fn reading(name: String, reader: Reader, start: u64) -> Actor {
        Actor::new(name, Machine::Reading(Box::new(reader)), start)
    }

    pub(crate) fn sweeping(name: String, sweep: Sweep) -> Actor {
        Actor::new(name, Machine::Sweeping(Box::new(sweep)), 0)
    }

    fn new(name: String, machine: Machine, expected_offset: u64) -> Actor {
        Actor {
            name,
            writer_id: None,
            machine,
            paused_until: Duration::ZERO,
            timer_at: None,
            pending: VecDeque::new(),
            appended: 0,
            expected_offset,
        }
    }

    pub(crate) fn is_live(&self) -> bool {
        !matches!(self.machine, Machine::Gone)
    }

    pub(crate) fn is_writer(&self) -> bool {
        matches!(self.machine, Machine::Claiming(_) | Machine::Writing(_))
    }

    pub(crate) fn is_reader(&self) -> bool {
        matches!(self.machine, Machine::Reading(_))
    }

    pub(crate) fn is_sweeping(&self) -> bool {
        matches!(self.machine, Machine::Sweeping(_))
    }

    pub(crate) fn is_paused(&self, now: Duration) -> bool {
        self.paused_until > now
    }

    pub(crate) fn writer(&mut self) -> Option<&mut Writer> {
        match &mut self.machine {
            Machine::Writing(writer) => Some(writer),
            _ => None,
        }
    }

    /// Appends a unique payload padded to roughly `padding` extra bytes.
    pub(crate) fn append(&mut self, padding: usize, now: Duration) {
        let Machine::Writing(writer) = &mut self.machine else {
            return;
        };
        self.appended += 1;
        let mut payload = format!("{}#{}:", self.name, self.appended).into_bytes();
        payload.resize(payload.len() + padding, b'x');
        let payload = Bytes::from(payload);
        if let Ok(offset) = writer.append(payload.clone(), now) {
            self.pending.push_back((offset, payload));
        }
    }

    pub(crate) fn crash(&mut self) {
        self.machine = Machine::Gone;
        self.pending.clear();
    }

    pub(crate) fn handle_io(&mut self, id: IoId, result: IoResult, now: Duration) {
        match &mut self.machine {
            Machine::Claiming(claim) => claim.handle_io(id, result, now),
            Machine::Writing(writer) => writer.handle_io(id, result, now),
            Machine::Reading(reader) => reader.handle_io(id, result, now),
            Machine::Sweeping(sweep) => sweep.handle_io(id, result, now),
            Machine::Gone => {}
        }
    }

    pub(crate) fn handle_timeout(&mut self, now: Duration) {
        match &mut self.machine {
            Machine::Claiming(claim) => claim.handle_timeout(now),
            Machine::Writing(writer) => writer.handle_timeout(now),
            Machine::Reading(reader) => reader.handle_timeout(now),
            Machine::Sweeping(sweep) => sweep.handle_timeout(now),
            Machine::Gone => {}
        }
    }

    pub(crate) fn poll_timeout(&self) -> Option<Duration> {
        match &self.machine {
            Machine::Claiming(claim) => claim.poll_timeout(),
            Machine::Writing(writer) => writer.poll_timeout(),
            Machine::Reading(reader) => reader.poll_timeout(),
            Machine::Sweeping(sweep) => sweep.poll_timeout(),
            Machine::Gone => None,
        }
    }

    /// Collects every request and observation the machine has ready.
    pub(crate) fn drain(
        &mut self,
        requests: &mut Vec<Request>,
        observations: &mut Vec<Observation>,
    ) {
        if let Machine::Claiming(claim) = &mut self.machine {
            requests.extend(std::iter::from_fn(|| claim.poll_request()));
            match claim.poll_outcome() {
                Some(Ok(writer)) => {
                    observations.push(Observation::Claimed);
                    self.machine = Machine::Writing(Box::new(writer));
                }
                Some(Err(error)) => {
                    observations.push(Observation::ClaimFailed(error));
                    self.machine = Machine::Gone;
                }
                None => {}
            }
        }
        match &mut self.machine {
            Machine::Writing(writer) => {
                requests.extend(std::iter::from_fn(|| writer.poll_request()));
                let mut stopped = false;
                while let Some(event) = writer.poll_event() {
                    match event {
                        WriterEvent::Durable { next_offset } => {
                            while let Some((offset, _)) = self.pending.front()
                                && *offset < next_offset
                            {
                                let (offset, payload) = self.pending.pop_front().unwrap();
                                observations.push(Observation::Acked { offset, payload });
                            }
                        }
                        WriterEvent::Trimmed { .. } => {}
                        WriterEvent::TrimFailed(_) => observations.push(Observation::TrimFailed),
                        WriterEvent::Stopped(error) => {
                            stopped = true;
                            let epoch = writer.epoch();
                            observations.push(Observation::WriterStopped { error, epoch });
                        }
                    }
                }
                if stopped {
                    self.crash();
                }
            }
            Machine::Reading(reader) => loop {
                match reader.poll_record() {
                    Some(Ok(record)) => observations.push(Observation::Delivered(record)),
                    Some(Err(error)) => {
                        observations.push(Observation::ReaderStopped(error));
                        self.machine = Machine::Gone;
                        break;
                    }
                    None => match reader.poll_request() {
                        Some(request) => requests.push(request),
                        None => break,
                    },
                }
            },
            Machine::Sweeping(sweep) => {
                requests.extend(std::iter::from_fn(|| sweep.poll_request()));
                if let Some(outcome) = sweep.poll_outcome() {
                    observations.push(Observation::SweepEnded(outcome));
                    self.machine = Machine::Gone;
                }
            }
            Machine::Claiming(_) | Machine::Gone => {}
        }
    }
}
