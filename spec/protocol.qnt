// Model of the Fencelog protocol, following the state machines in fencelog-core step by step.
//
// Every store request is one atomic step. With LATE_WRITES, a write may also time out, after
// which the writer retries while the timed-out copy stays in flight and may land at any point.
// A process may pause at any point or stop for good, which also covers crashes, and nothing
// depends on time.
module fencelog {
  // How many records each writer session appends.
  const APPENDS: str -> int
  const READERS: Set[str]
  const MAX_FENCE_ATTEMPTS: int
  // Whether writes time out and may land later.
  const LATE_WRITES: bool

  pure val WRITERS = APPENDS.keys()

  pure val NO_OFFSET = -1
  pure val END_OF_LOG = 1000

  // ---- Objects

  type Manifest = {
    epoch: int,
    writer: str,
    trimBefore: int,
    trimSegment: int,
    collectedBefore: int,
  }

  type StoredManifest = NoManifest | Stored(Manifest)

  // A segment holds records `batch` to `batch + count - 1` of its writer, at offsets from
  // `first`. Everything except `batch` is the segment header.
  type Segment = { slot: int, epoch: int, writer: str, first: int, count: int, batch: int }

  type MaybeSegment = Absent | Present(Segment)

  type Payload = (str, int)

  type Record = (int, Payload)

  pure def isFence(segment: Segment): bool = segment.count == 0

  pure def end(segment: Segment): int = segment.first + segment.count

  pure def sameHeader(a: Segment, b: Segment): bool = and {
    a.slot == b.slot,
    a.epoch == b.epoch,
    a.writer == b.writer,
    a.first == b.first,
    a.count == b.count,
  }

  pure def records(segment: Segment): Set[Record] =
    0.to(segment.count - 1).map(i => (segment.first + i, (segment.writer, segment.batch + i)))

  // ---- Store

  // `version` counts manifest writes, so 0 means that there is no manifest.
  type Store = {
    manifest: StoredManifest,
    version: int,
    segments: int -> Segment,
    inflight: Set[Write],
  }

  // A manifest write that expects version 0 creates the manifest.
  type Write =
    | PutManifest({ body: Manifest, expected: int })
    | PutSegment(Segment)
    | DeleteSegment(int)

  type Outcome = Ok | Conflict | NotFound

  // Versions only grow, so a manifest write that expects an older one can never land.
  pure def canLand(store: Store, write: Write): bool = match write {
    | PutManifest(conditional) => conditional.expected >= store.version
    | _ => true
  }

  pure def send(store: Store, writes: Set[Write]): Store =
    { ...store, inflight: store.inflight.union(writes).filter(write => canLand(store, write)) }

  pure def apply(store: Store, write: Write): (Store, Outcome) = match write {
    | PutManifest(conditional) =>
      if (conditional.expected == store.version)
        val updated = { ...store, manifest: Stored(conditional.body), version: store.version + 1 }
        ({ ...updated, inflight: updated.inflight.filter(w => canLand(updated, w)) }, Ok)
      else if (store.version == 0)
        (store, NotFound)
      else
        (store, Conflict)
    | PutSegment(segment) =>
      if (store.segments.keys().contains(segment.slot))
        (store, Conflict)
      else
        ({ ...store, segments: store.segments.put(segment.slot, segment) }, Ok)
    | DeleteSegment(slot) =>
      val kept = store.segments.keys().exclude(Set(slot))
      ({ ...store, segments: kept.mapBy(s => store.segments.get(s)) }, Ok)
  }

  pure def segmentAt(store: Store, slot: int): MaybeSegment =
    if (store.segments.keys().contains(slot)) Present(store.segments.get(slot)) else Absent

  // ---- Segment search, as in search.rs

  type Search = {
    floor: int,
    findTail: bool,
    offset: int,
    below: MaybeSegment,
    above: int,
    step: int,
    fenceRunFirst: int,
    fenceRunNext: int,
  }

  pure def newSearch(floor: int, findTail: bool, offset: int): Search = {
    floor: floor,
    findTail: findTail,
    offset: offset,
    below: Absent,
    above: 0,
    step: 1,
    fenceRunFirst: 0,
    fenceRunNext: 0,
  }

  pure def tailSearch(floor: int): Search = newSearch(floor, true, 0)

  pure def offsetSearch(floor: int, offset: int): Search = newSearch(floor, false, offset)

  pure def belowSlot(search: Search): int = match search.below {
    | Present(segment) => segment.slot
    | Absent => search.floor - 1
  }

  pure def searching(search: Search): bool = probe(search) > 0

  // The next slot to read, or 0 once the search has finished.
  pure def probe(search: Search): int =
    val below = belowSlot(search)
    if (search.fenceRunFirst > 0) search.fenceRunNext
    else if (search.above == 0) below + search.step
    else if (search.above <= below + 1) 0
    else below + (search.above - below) / 2

  pure def observe(search: Search, slot: int, found: MaybeSegment): Search =
    val fence = match found { | Present(segment) => isFence(segment) | Absent => false }
    val comesBefore = match found {
      | Present(segment) => search.findTail or end(segment) <= search.offset
      | Absent => false
    }
    val fencesFrom = search.fenceRunFirst
    val outsideRun = { ...search, fenceRunFirst: 0, fenceRunNext: 0 }
    if (not(search.findTail) and fence)
      stepOverFence(search, slot)
    else if (comesBefore)
      { ...outsideRun, below: found, step: if (search.above == 0) search.step * 2 else search.step }
    else
      { ...outsideRun, above: if (fencesFrom > 0) fencesFrom else slot }

  pure def stepOverFence(search: Search, slot: int): Search =
    val first = if (search.fenceRunFirst > 0) search.fenceRunFirst else slot
    if (search.above == slot + 1)
      { ...search, above: first, fenceRunFirst: 0, fenceRunNext: 0 }
    else
      { ...search, fenceRunFirst: first, fenceRunNext: slot + 1 }

  // ---- Processes

  type ClaimStep =
    | ReadManifest
    | WriteManifest({ proposal: Manifest, expected: int })
    | CheckManifestWrite({ proposal: Manifest, expected: int })
    | FindTail({ manifest: Manifest, search: Search })
    | FindNextOffset({ manifest: Manifest, fenceAt: int, search: Search })
    | WriteFence({ manifest: Manifest, fence: Segment })
    | CheckFenceWrite({ manifest: Manifest, fence: Segment })
    | Confirm({ manifest: Manifest, fence: Segment })

  type Claim = { step: ClaimStep, lostFenceSlots: int }

  type Commit = Idle | Writing(Segment) | CheckingOwner(Segment)

  type Maintenance =
    | Rest
    | FindTrimSegment({ target: int, search: Search })
    | UpdateManifest({ proposal: Manifest, expected: int })
    | CheckManifestUpdate({ proposal: Manifest, expected: int })
    | Inspect({ upTo: int, cursor: int })
    | Delete({ upTo: int, cursor: int })

  // `appended` records were appended, and the first `batched` of them were handed to commits.
  type Writer = {
    manifest: Manifest,
    version: int,
    nextSegment: int,
    durable: int,
    appended: int,
    batched: int,
    commit: Commit,
    trimRequested: int,
    collection: int,
    maintenance: Maintenance,
  }

  type Session = Claiming(Claim) | Active(Writer) | Stopped

  type ReaderEnd = Trimmed | Corrupt

  type ReaderPhase =
    | Open
    | Recheck({ segment: int, expected: int, discontinuous: bool })
    | Seek(Search)
    | Read({ segment: int, expected: int })
    | Done(ReaderEnd)

  // Every reader starts at offset 0.
  type Reader = { position: int, phase: ReaderPhase, delivered: int -> Payload }

  // ---- State

  var store: Store
  var sessions: str -> Session
  var readers: str -> Reader

  // History for the invariants: acknowledged records, successful claims, the highest trim a
  // writer reported, and the highest value each manifest field ever had.
  var acked: Set[Record]
  var claims: Set[Claimed]
  var trimmedTo: int
  var highWater: Manifest

  pure val emptyStore: Store = { manifest: NoManifest, version: 0, segments: Map(), inflight: Set() }

  pure val noManifest: Manifest =
    { epoch: 0, writer: "", trimBefore: 0, trimSegment: 1, collectedBefore: 1 }

  pure def max(a: int, b: int): int = if (a > b) a else b

  pure def raise(mark: Manifest, stored: StoredManifest): Manifest = match stored {
    | Stored(m) => {
      epoch: max(mark.epoch, m.epoch),
      writer: m.writer,
      trimBefore: max(mark.trimBefore, m.trimBefore),
      trimSegment: max(mark.trimSegment, m.trimSegment),
      collectedBefore: max(mark.collectedBefore, m.collectedBefore),
    }
    | NoManifest => mark
  }

  // A successful claim: its writer, epoch, fence and first offset.
  type Claimed = { writer: str, epoch: int, fence: int, start: int }

  // What one step of a writer session changes.
  type Transition = {
    store: Store,
    session: Session,
    acked: Set[Record],
    claims: Set[Claimed],
    trimmedTo: int,
  }

  pure def moveTo(store: Store, session: Session): Transition =
    { store: store, session: session, acked: Set(), claims: Set(), trimmedTo: 0 }

  // ---- Claim, as in claim.rs

  pure def claiming(store: Store, claim: Claim, step: ClaimStep): Transition =
    moveTo(store, Claiming({ ...claim, step: step }))

  pure def propose(w: str, current: Manifest, version: int): ClaimStep =
    WriteManifest({ proposal: { ...current, epoch: current.epoch + 1, writer: w }, expected: version })

  pure def createLog(w: str): ClaimStep =
    WriteManifest({ proposal: { ...noManifest, epoch: 1, writer: w }, expected: 0 })

  pure def continueTailSearch(w: str, manifest: Manifest, search: Search): ClaimStep =
    if (searching(search))
      FindTail({ manifest: manifest, search: search })
    else match search.below {
      | Present(last) =>
        if (isFence(last))
          continueOffsetSearch(w, manifest, search.above, offsetSearch(manifest.trimSegment, END_OF_LOG))
        else
          writeFence(w, manifest, search.above, end(last))
      | Absent => writeFence(w, manifest, search.above, manifest.trimBefore)
    }

  pure def continueOffsetSearch(w: str, manifest: Manifest, fenceAt: int, search: Search): ClaimStep =
    if (searching(search))
      FindNextOffset({ manifest: manifest, fenceAt: fenceAt, search: search })
    else match search.below {
      | Present(lastData) => writeFence(w, manifest, fenceAt, end(lastData))
      | Absent => writeFence(w, manifest, fenceAt, manifest.trimBefore)
    }

  pure def writeFence(w: str, manifest: Manifest, slot: int, nextOffset: int): ClaimStep =
    val fence = {
      slot: slot,
      epoch: manifest.epoch,
      writer: w,
      first: nextOffset,
      count: 0,
      batch: 0,
    }
    WriteFence({ manifest: manifest, fence: fence })

  pure def advanceClaim(store: Store, w: str, claim: Claim): Transition = match claim.step {
    | ReadManifest => match store.manifest {
      | Stored(current) => claiming(store, claim, propose(w, current, store.version))
      | NoManifest => claiming(store, claim, createLog(w))
    }
    | WriteManifest(p) =>
      val result = apply(store, PutManifest({ body: p.proposal, expected: p.expected }))
      match result._2 {
        | Ok => claiming(result._1, claim, continueTailSearch(w, p.proposal, tailSearch(p.proposal.trimSegment)))
        | _ => claiming(result._1, claim, CheckManifestWrite(p))
      }
    | CheckManifestWrite(p) => match store.manifest {
      | Stored(current) =>
        if (current == p.proposal)
          claiming(store, claim, continueTailSearch(w, p.proposal, tailSearch(p.proposal.trimSegment)))
        else if (current.epoch >= p.proposal.epoch)
          moveTo(store, Stopped)
        else
          claiming(store, claim, propose(w, current, store.version))
      | NoManifest => moveTo(store, Stopped)
    }
    | FindTail(s) =>
      val slot = probe(s.search)
      val search = observe(s.search, slot, segmentAt(store, slot))
      claiming(store, claim, continueTailSearch(w, s.manifest, search))
    | FindNextOffset(s) =>
      val slot = probe(s.search)
      val search = observe(s.search, slot, segmentAt(store, slot))
      claiming(store, claim, continueOffsetSearch(w, s.manifest, s.fenceAt, search))
    | WriteFence(f) =>
      val result = apply(store, PutSegment(f.fence))
      match result._2 {
        | Ok => claiming(result._1, claim, Confirm(f))
        | _ => claiming(result._1, claim, CheckFenceWrite(f))
      }
    | CheckFenceWrite(f) => match segmentAt(store, f.fence.slot) {
      | Present(found) =>
        if (sameHeader(found, f.fence))
          claiming(store, claim, Confirm(f))
        else if (found.epoch > f.manifest.epoch or claim.lostFenceSlots + 1 >= MAX_FENCE_ATTEMPTS)
          moveTo(store, Stopped)
        else
          val search = observe(tailSearch(f.fence.slot), f.fence.slot, Present(found))
          val lost = { ...claim, lostFenceSlots: claim.lostFenceSlots + 1 }
          claiming(store, lost, continueTailSearch(w, f.manifest, search))
      | Absent => moveTo(store, Stopped)
    }
    | Confirm(f) => match store.manifest {
      | Stored(current) =>
        if (current.epoch == f.manifest.epoch and current.writer == w)
          val writer = scheduleCollection({
            manifest: current,
            version: store.version,
            nextSegment: f.fence.slot + 1,
            durable: f.fence.first,
            appended: 0,
            batched: 0,
            commit: Idle,
            trimRequested: NO_OFFSET,
            collection: 0,
            maintenance: Rest,
          })
          { ...moveTo(store, Active(writer)), claims: Set({ writer: w, epoch: current.epoch, fence: f.fence.slot, start: f.fence.first }) }
        else
          moveTo(store, Stopped)
      | NoManifest => moveTo(store, Stopped)
    }
  }

  // ---- Writer, as in writer.rs

  pure def active(store: Store, writer: Writer): Transition = moveTo(store, Active(writer))

  pure def startCommit(w: str, writer: Writer): Writer =
    val segment = {
      slot: writer.nextSegment,
      epoch: writer.manifest.epoch,
      writer: w,
      first: writer.durable,
      count: writer.appended - writer.batched,
      batch: writer.batched,
    }
    { ...writer, batched: writer.appended, commit: Writing(segment) }

  pure def committed(store: Store, writer: Writer, segment: Segment): Transition =
    val after = { ...writer, durable: end(segment), nextSegment: segment.slot + 1, commit: Idle }
    { ...active(store, after), acked: records(segment) }

  pure def advanceCommit(store: Store, writer: Writer): Transition = match writer.commit {
    | Writing(segment) =>
      val result = apply(store, PutSegment(segment))
      match result._2 {
        | Ok => committed(result._1, writer, segment)
        | _ => active(result._1, { ...writer, commit: CheckingOwner(segment) })
      }
    | CheckingOwner(segment) => match segmentAt(store, segment.slot) {
      | Present(found) =>
        if (sameHeader(found, segment))
          committed(store, writer, segment)
        else if (isFence(found) and found.epoch < writer.manifest.epoch)
          val moved = { ...segment, slot: segment.slot + 1 }
          active(store, { ...writer, nextSegment: moved.slot, commit: Writing(moved) })
        else
          moveTo(store, Stopped)
      | Absent => moveTo(store, Stopped)
    }
    | Idle => active(store, writer)
  }

  pure def scheduleCollection(writer: Writer): Writer =
    if (writer.collection == 0 and writer.manifest.collectedBefore < writer.manifest.trimSegment)
      { ...writer, collection: writer.manifest.trimSegment }
    else
      writer

  pure def proposeUpdate(writer: Writer, proposal: Manifest): Writer =
    { ...writer, maintenance: UpdateManifest({ proposal: proposal, expected: writer.version }) }

  pure def continueTrim(writer: Writer, target: int, search: Search): Writer =
    if (searching(search))
      { ...writer, maintenance: FindTrimSegment({ target: target, search: search }) }
    else
      proposeUpdate(writer, { ...writer.manifest, trimBefore: target, trimSegment: search.above })

  pure def inspect(writer: Writer, upTo: int, cursor: int): Writer =
    if (cursor < upTo)
      { ...writer, maintenance: Inspect({ upTo: upTo, cursor: cursor }) }
    else if (upTo > writer.manifest.collectedBefore)
      proposeUpdate(writer, { ...writer.manifest, collectedBefore: upTo })
    else
      { ...writer, maintenance: Rest }

  pure def manifestUpdated(store: Store, writer: Writer, manifest: Manifest, version: int): Transition =
    val collection = if (writer.collection <= manifest.collectedBefore) 0 else writer.collection
    val after = scheduleCollection({
      ...writer,
      manifest: manifest,
      version: version,
      collection: collection,
      maintenance: Rest,
    })
    val trimmed = if (manifest.trimBefore > writer.manifest.trimBefore) manifest.trimBefore else 0
    { ...active(store, after), trimmedTo: trimmed }

  pure def trimming(writer: Writer): bool = match writer.maintenance {
    | FindTrimSegment(_) => true
    | UpdateManifest(p) => p.proposal.trimBefore > writer.manifest.trimBefore
    | CheckManifestUpdate(p) => p.proposal.trimBefore > writer.manifest.trimBefore
    | _ => false
  }

  pure def startTrim(writer: Writer): Writer =
    val target = writer.trimRequested
    val after = { ...writer, trimRequested: NO_OFFSET }
    if (target > writer.manifest.trimBefore)
      continueTrim(after, target, offsetSearch(writer.manifest.trimSegment, target))
    else
      after

  pure def advanceMaintenance(store: Store, w: str, writer: Writer): Transition = match writer.maintenance {
    | FindTrimSegment(t) =>
      val slot = probe(t.search)
      active(store, continueTrim(writer, t.target, observe(t.search, slot, segmentAt(store, slot))))
    | UpdateManifest(p) =>
      val result = apply(store, PutManifest({ body: p.proposal, expected: p.expected }))
      match result._2 {
        | Ok => manifestUpdated(result._1, writer, p.proposal, result._1.version)
        | _ => active(result._1, { ...writer, maintenance: CheckManifestUpdate(p) })
      }
    | CheckManifestUpdate(p) => match store.manifest {
      | Stored(current) =>
        if (current == p.proposal)
          manifestUpdated(store, writer, current, store.version)
        else if (current.epoch != writer.manifest.epoch or current.writer != w)
          moveTo(store, Stopped)
        else
          val retrim =
            if (p.proposal.trimBefore > writer.manifest.trimBefore)
              max(writer.trimRequested, p.proposal.trimBefore)
            else
              writer.trimRequested
          manifestUpdated(store, { ...writer, trimRequested: retrim }, current, store.version)
      | NoManifest => moveTo(store, Stopped)
    }
    | Inspect(i) => match segmentAt(store, i.cursor) {
      | Present(segment) =>
        if (isFence(segment))
          active(store, inspect(writer, i.upTo, i.cursor + 1))
        else
          active(store, { ...writer, maintenance: Delete(i) })
      | Absent => active(store, inspect(writer, i.upTo, i.cursor + 1))
    }
    | Delete(d) =>
      val result = apply(store, DeleteSegment(d.cursor))
      active(result._1, inspect(writer, d.upTo, d.cursor + 1))
    | Rest => active(store, writer)
  }

  // ---- Reader, as in reader.rs

  pure def resume(reader: Reader, manifest: Manifest, phase: ReaderPhase): Reader =
    val seek = { ...reader, phase: Seek(offsetSearch(manifest.trimSegment, reader.position)) }
    if (reader.position < manifest.trimBefore)
      { ...reader, phase: Done(Trimmed) }
    else match phase {
      | Recheck(r) =>
        if (r.segment <= manifest.trimSegment) seek
        else if (r.discontinuous) { ...reader, phase: Done(Corrupt) }
        else { ...reader, phase: Read({ segment: r.segment, expected: r.expected }) }
      | _ => seek
    }

  pure def deliver(reader: Reader, segment: Segment): Reader =
    val fresh = records(segment).filter(r => r._1 >= reader.position)
    {
      ...reader,
      position: max(reader.position, end(segment)),
      phase: Read({ segment: segment.slot + 1, expected: end(segment) }),
      delivered: fresh.fold(reader.delivered, (delivered, r) => delivered.put(r._1, r._2)),
    }

  pure def advanceReader(store: Store, reader: Reader): Reader = match reader.phase {
    | Open => match store.manifest {
      | Stored(manifest) => resume(reader, manifest, Open)
      | NoManifest => reader
    }
    | Recheck(r) => match store.manifest {
      | Stored(manifest) => resume(reader, manifest, Recheck(r))
      | NoManifest => reader
    }
    | Seek(search) =>
      val slot = probe(search)
      val after = observe(search, slot, segmentAt(store, slot))
      if (searching(after))
        { ...reader, phase: Seek(after) }
      else
        val expected = match after.below { | Present(data) => end(data) | Absent => NO_OFFSET }
        { ...reader, phase: Read({ segment: after.above, expected: expected }) }
    | Read(r) => match segmentAt(store, r.segment) {
      | Present(segment) =>
        if (isFence(segment))
          { ...reader, phase: Read({ ...r, segment: r.segment + 1 }) }
        else if (segment.first > reader.position or (r.expected != NO_OFFSET and r.expected != segment.first))
          { ...reader, phase: Recheck({ segment: r.segment, expected: r.expected, discontinuous: true }) }
        else
          deliver(reader, segment)
      | Absent => { ...reader, phase: Recheck({ segment: r.segment, expected: r.expected, discontinuous: false }) }
    }
    | Done(_) => reader
  }

  // ---- Steps

  pure def when(condition: bool, transition: Transition): Set[Transition] =
    if (condition) Set(transition) else Set()

  pure def pendingWrites(session: Session): Set[Write] = match session {
    | Claiming(claim) => match claim.step {
      | WriteManifest(p) => Set(PutManifest({ body: p.proposal, expected: p.expected }))
      | WriteFence(f) => Set(PutSegment(f.fence))
      | _ => Set()
    }
    | Active(writer) =>
      val commit = match writer.commit { | Writing(segment) => Set(PutSegment(segment)) | _ => Set() }
      val maintenance = match writer.maintenance {
        | UpdateManifest(p) => Set(PutManifest({ body: p.proposal, expected: p.expected }))
        | Delete(d) => Set(DeleteSegment(d.cursor))
        | _ => Set()
      }
      commit.union(maintenance)
    | Stopped => Set()
  }

  // Steps that change nothing but the writer's own state.
  pure def localSteps(w: str, writer: Writer): Set[Writer] =
    val trimTargets = (writer.manifest.trimBefore + 1).to(writer.durable)
    val idle = writer.maintenance == Rest
    Set(
      if (writer.appended < APPENDS.get(w)) Set({ ...writer, appended: writer.appended + 1 }) else Set(),
      if (writer.commit == Idle and writer.appended > writer.batched) Set(startCommit(w, writer)) else Set(),
      trimTargets.map(target => { ...writer, trimRequested: max(writer.trimRequested, target) }),
      if (idle and writer.trimRequested != NO_OFFSET) Set(startTrim(writer)) else Set(),
      // Deletion waits for a grace period, which may end at any point.
      if (idle and writer.trimRequested == NO_OFFSET and writer.collection > 0)
        Set(inspect(writer, writer.collection, writer.manifest.collectedBefore))
      else
        Set(),
      // The maintenance lane gives up once its retries fail, and fails the trim in progress.
      if (not(idle))
        Set({ ...writer, maintenance: Rest, trimRequested: if (trimming(writer)) NO_OFFSET else writer.trimRequested })
      else
        Set(),
    ).flatten()

  // Local steps commute with the steps of every other process, so they run right before the
  // writer's next store request. The search for their closure ends far within LOCAL_STEPS rounds.
  pure val LOCAL_STEPS = 16

  pure def localClosure(w: str, writer: Writer): Set[Writer] =
    val start = { reached: Set(writer), fresh: Set(writer) }
    val closure = range(0, LOCAL_STEPS).foldl(start, (search, _) =>
      val found = search.fresh.map(x => localSteps(w, x)).flatten().exclude(search.reached)
      { reached: search.reached.union(found), fresh: found }
    )
    closure.reached

  pure def storeSteps(store: Store, w: str, writer: Writer): Set[Transition] = Set(
    when(writer.commit != Idle, advanceCommit(store, writer)),
    when(writer.maintenance != Rest, advanceMaintenance(store, w, writer)),
  ).flatten()

  // A timed-out write is sent again, and the timed-out copy may still land later.
  pure def timeouts(store: Store, session: Session): Set[Transition] =
    if (LATE_WRITES) pendingWrites(session).map(write => moveTo(send(store, Set(write)), session)) else Set()

  pure def sessionSteps(store: Store, w: str, session: Session): Set[Transition] = match session {
    | Claiming(claim) => Set(advanceClaim(store, w, claim)).union(timeouts(store, session))
    | Active(writer) =>
      localClosure(w, writer).map(local =>
        storeSteps(store, w, local).union(timeouts(store, Active(local)))
      ).flatten()
    | Stopped => Set()
  }

  // ---- Actions

  action sessionStep(w: str): bool = all {
    nondet t = sessionSteps(store, w, sessions.get(w)).oneOf()
    all {
      store' = t.store,
      sessions' = sessions.set(w, t.session),
      readers' = readers,
      acked' = acked.union(t.acked),
      claims' = claims.union(t.claims),
      trimmedTo' = max(trimmedTo, t.trimmedTo),
      highWater' = raise(highWater, t.store.manifest),
    },
  }

  action lateWriteLands: bool = all {
    nondet write = store.inflight.oneOf()
    val landed = apply({ ...store, inflight: store.inflight.exclude(Set(write)) }, write)._1
    all {
      store' = landed,
      sessions' = sessions,
      readers' = readers,
      acked' = acked,
      claims' = claims,
      trimmedTo' = trimmedTo,
      highWater' = raise(highWater, landed.manifest),
    },
  }

  action readerStep(r: str): bool =
    val reader = advanceReader(store, readers.get(r))
    all {
      reader != readers.get(r),
      store' = store,
      sessions' = sessions,
      readers' = readers.set(r, reader),
      acked' = acked,
      claims' = claims,
      trimmedTo' = trimmedTo,
      highWater' = highWater,
    }

  action init = all {
    store' = emptyStore,
    sessions' = WRITERS.mapBy(_ => Claiming({ step: ReadManifest, lostFenceSlots: 0 })),
    readers' = READERS.mapBy(_ => { position: 0, phase: Open, delivered: Map() }),
    acked' = Set(),
    claims' = Set(),
    trimmedTo' = 0,
    highWater' = noManifest,
  }

  action step = any {
    nondet w = WRITERS.oneOf()
    sessionStep(w),
    lateWriteLands,
    nondet r = READERS.oneOf()
    readerStep(r),
  }

  // ---- Invariants

  val manifest: Manifest = match store.manifest { | Stored(m) => m | NoManifest => noManifest }

  val liveSegments: Set[Segment] =
    store.segments.keys().filter(s => s >= manifest.trimSegment).map(s => store.segments.get(s))

  val liveData: Set[Segment] = liveSegments.filter(s => not(isFence(s)))

  val liveRecords: Set[Record] =
    liveData.fold(Set(), (acc, s) => acc.union(records(s))).filter(r => r._1 >= manifest.trimBefore)

  val deliveredRecords: Set[Record] = READERS.fold(Set(), (acc, r) =>
    val reader = readers.get(r)
    acc.union(reader.delivered.keys().map(offset => (offset, reader.delivered.get(offset))))
  )

  pure def oneToOne(records: Set[Record]): bool =
    records.forall(a => records.forall(b => (a._1 == b._1) iff (a._2 == b._2)))

  invariant manifestIsWellFormed =
    1 <= manifest.collectedBefore and manifest.collectedBefore <= manifest.trimSegment

  // 1. Offsets are unique, increasing and without gaps.
  invariant offsetsAreUniqueAndGapless = and {
    liveSegments.forall(s => s.slot == manifest.trimSegment or store.segments.keys().contains(s.slot - 1)),
    liveData.forall(d =>
      val before = liveData.filter(e => e.slot < d.slot)
      if (before == Set())
        d.first <= manifest.trimBefore
      else
        before.exists(e => end(e) == d.first and before.forall(o => o.slot <= e.slot))
    ),
    liveData != Set() implies liveData.exists(d => end(d) >= manifest.trimBefore),
    oneToOne(liveRecords),
    oneToOne(acked),
    // A writer starts after every record of an earlier epoch.
    claims.forall(c => acked.forall(r =>
      r._1 >= c.start implies claims.exists(e => e.writer == r._2._1 and e.epoch >= c.epoch)
    )),
  }

  // 2. Acknowledged appends stay in the log, at their offsets, until they are trimmed.
  invariant ackedAppendsSurvive = acked.filter(r => r._1 >= manifest.trimBefore).subseteq(liveRecords)

  // 3. A fenced writer never commits or trims. Its commits come before the fence of every later
  // claim, its data never follows a newer epoch, and the manifest never goes back.
  invariant fencedWritersCannotWrite = and {
    liveData.forall(d => claims.forall(c => c.epoch > d.epoch implies d.slot < c.fence)),
    liveData.forall(d => liveSegments.forall(s => s.slot < d.slot implies s.epoch <= d.epoch)),
    manifest.epoch == highWater.epoch,
    manifest.trimBefore == highWater.trimBefore,
    manifest.trimSegment == highWater.trimSegment,
    manifest.collectedBefore == highWater.collectedBefore,
    trimmedTo <= manifest.trimBefore,
  }

  // 4. Every reader sees a prefix of the same log.
  invariant readersSeeOneLog = and {
    READERS.forall(r =>
      val reader = readers.get(r)
      reader.delivered.keys() == 0.to(reader.position - 1) and reader.phase != Done(Corrupt)
    ),
    oneToOne(acked.union(deliveredRecords)),
    deliveredRecords.filter(r => r._1 >= manifest.trimBefore).subseteq(liveRecords),
  }

  // ---- Observations, which show that the checks above cover the hard cases

  observation readerPassesLostClaim = liveData.exists(d =>
    val fenced = liveSegments.exists(f => f.slot == d.slot - 1 and isFence(f) and f.epoch < d.epoch)
    fenced and READERS.exists(r => readers.get(r).position >= end(d))
  )

  observation readerIsTrimmed = READERS.exists(r => readers.get(r).phase == Done(Trimmed))

  observation trimmedSegmentsAreCollected = manifest.collectedBefore > 1

  observation lateWriteRestoresCollectedSegment =
    store.segments.keys().exists(s => s < manifest.collectedBefore and not(isFence(store.segments.get(s))))

  observation batchMovesPastLostClaim = liveData.exists(d =>
    liveSegments.exists(f => f.slot == d.slot - 1 and isFence(f) and f.epoch < d.epoch and f.writer != d.writer)
  )

  observation staleFenceInLiveLog = liveSegments.exists(f =>
    val before = liveData.filter(d => d.slot < f.slot)
    isFence(f) and f.first != before.fold(manifest.trimBefore, (offset, d) => max(offset, end(d)))
  )
}

module writers {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = true,
  ).*
}

module readers {
  import fencelog(
    APPENDS = Map("a" -> 2, "b" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = false,
  ).*
}

module claims {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 0, "c" -> 0, "d" -> 0),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = false,
  ).*
}
