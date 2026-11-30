// Model of the Fencelog protocol, following the state machines in fencelog-core step by step.
//
// Every store request is one atomic step. A write of a kind in LATE_WRITES may also time out,
// after which the writer retries while the timed-out copy stays in flight and may land at any
// point.
// A process may pause at any point or stop for good, which also covers crashes, and nothing
// depends on time. Compaction may replace any run of segments that starts at the segment floor,
// which covers every chunk size.
module fencelog {
  // How many records each writer session appends.
  const APPENDS: str -> int
  const READERS: Set[str]
  const MAX_FENCE_ATTEMPTS: int
  // Kinds of writes that may time out and land later: "manifest", "segment", "chunk" and "delete".
  const LATE_WRITES: Set[str]
  // Whether writers compact segments into chunks.
  const COMPACTION: bool
  // Whether reader and trim searches may probe any slot they have left, instead of only galloping
  // and bisecting. Each probe then branches, so only small configurations can afford it.
  const ANY_PROBE_ORDER: bool

  pure val WRITERS = APPENDS.keys()

  // No segment is ever written past this slot: each batch takes one slot, and each claim at most
  // MAX_FENCE_ATTEMPTS.
  pure val LAST_SLOT = WRITERS.fold(0, (slots, w) => slots + APPENDS.get(w) + MAX_FENCE_ATTEMPTS)

  pure val NO_OFFSET = -1
  pure val END_OF_LOG = 1000

  // ---- Objects

  type Manifest = {
    epoch: int,
    writer: str,
    trimBefore: int,
    compactedBefore: int,
    segmentFloor: int,
    segmentsCollectedBefore: int,
    chunkFloor: int,
    nextChunk: int,
    chunksCollectedBefore: int,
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

  // A chunk holds the records of the segments from `firstSegment` up to `endSegment`, at offsets
  // from `first`.
  type Chunk = { num: int, firstSegment: int, endSegment: int, first: int, count: int, records: Set[Record] }

  pure def chunkEnd(chunk: Chunk): int = chunk.first + chunk.count

  // A chunk as the segment search sees it.
  pure def asSegment(chunk: Chunk): Segment =
    { slot: chunk.num, epoch: 0, writer: "", first: chunk.first, count: chunk.count, batch: 0 }

  pure def segmentsFrom(manifest: Manifest): int =
    if (manifest.trimBefore > manifest.compactedBefore) manifest.trimBefore else manifest.compactedBefore

  // ---- Store

  // `version` counts manifest writes, so 0 means that there is no manifest.
  type Store = {
    manifest: StoredManifest,
    version: int,
    segments: int -> Segment,
    chunks: int -> Chunk,
    inflight: Set[Write],
  }

  // A manifest write that expects version 0 creates the manifest.
  type Write =
    | PutManifest({ body: Manifest, expected: int })
    | PutSegment(Segment)
    | DeleteSegment(int)
    | PutChunk(Chunk)
    | DeleteChunk(int)

  type Outcome = Ok | Conflict | NotFound

  // Versions only grow, so a manifest write that expects an older one can never land.
  pure def canLand(store: Store, write: Write): bool = match write {
    | PutManifest(conditional) => conditional.expected >= store.version
    | _ => true
  }

  pure def kind(write: Write): str = match write {
    | PutManifest(_) => "manifest"
    | PutSegment(_) => "segment"
    | PutChunk(_) => "chunk"
    | DeleteSegment(_) => "delete"
    | DeleteChunk(_) => "delete"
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
    | PutChunk(chunk) =>
      if (store.chunks.keys().contains(chunk.num))
        (store, Conflict)
      else
        ({ ...store, chunks: store.chunks.put(chunk.num, chunk) }, Ok)
    | DeleteChunk(num) =>
      val kept = store.chunks.keys().exclude(Set(num))
      ({ ...store, chunks: kept.mapBy(c => store.chunks.get(c)) }, Ok)
  }

  pure def segmentAt(store: Store, slot: int): MaybeSegment =
    if (store.segments.keys().contains(slot)) Present(store.segments.get(slot)) else Absent

  type MaybeChunk = NoChunk | SomeChunk(Chunk)

  pure def chunkAt(store: Store, num: int): MaybeChunk =
    if (store.chunks.keys().contains(num)) SomeChunk(store.chunks.get(num)) else NoChunk

  // ---- Segment search, as in search.rs

  type Search = {
    floor: int,
    findTail: bool,
    offset: int,
    below: MaybeSegment,
    above: int,
    aboveFirst: int,
    step: int,
    fenceRunFirst: int,
    fenceRunNext: int,
    guided: bool,
  }

  // `above` is 0 until the search knows an upper bound. `aboveFirst` is the offset of the first
  // record from `above` on, once the search knows that reading the offset starts there.
  pure def newSearch(floor: int, findTail: bool, offset: int): Search = {
    floor: floor,
    findTail: findTail,
    offset: offset,
    below: Absent,
    above: 0,
    aboveFirst: NO_OFFSET,
    step: 1,
    fenceRunFirst: 0,
    fenceRunNext: 0,
    guided: false,
  }

  pure def tailSearch(floor: int): Search = newSearch(floor, true, 0)

  pure def offsetSearch(floor: int, offset: int): Search = newSearch(floor, false, offset)

  pure def segmentSearch(manifest: Manifest, offset: int): Search =
    { ...offsetSearch(manifest.segmentFloor, offset), guided: true }

  pure def chunkSearch(manifest: Manifest, offset: int): Search = {
    ...offsetSearch(manifest.chunkFloor, offset),
    above: manifest.nextChunk,
    guided: true,
  }

  // Whether `above` is known to be where reading the offset starts.
  pure def holdsOffset(search: Search): bool = search.aboveFirst != NO_OFFSET

  pure def startOffset(search: Search): int =
    if (holdsOffset(search)) search.aboveFirst
    else match search.below { | Present(data) => end(data) | Absent => NO_OFFSET }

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
    else if (search.above <= below + 1 or holdsOffset(search)) 0
    else below + (search.above - below) / 2

  // Slots the search may probe next. A guided search may probe any slot it has left, which
  // covers every estimate in search.rs, since any slot past LAST_SLOT stays missing like the
  // first one.
  pure def probes(search: Search): Set[int] =
    if (ANY_PROBE_ORDER and search.guided and search.fenceRunFirst == 0 and searching(search))
      val first = belowSlot(search) + 1
      val last = if (search.above == 0) max(LAST_SLOT + 1, first) else search.above - 1
      first.to(last).union(Set(probe(search)))
    else
      Set(probe(search))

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
      val first = match found { | Present(segment) => segment.first | Absent => NO_OFFSET }
      val holdsOffset = first <= search.offset
      { ...outsideRun, above: if (fencesFrom > 0) fencesFrom else slot, aboveFirst: if (holdsOffset) first else NO_OFFSET }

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

  // Data segments and chunks below these are deleted once the grace period has passed.
  type Collection = { segments: int, chunks: int }

  type ScheduledCollection = NoCollection | Due(Collection)

  // The records of the segments from the segment floor up to `cursor`, for a chunk that replaces
  // the segments up to `end`. `first` is NO_OFFSET until a data segment was read.
  type ChunkBuilder = { cursor: int, end: int, first: int, next: int, records: Set[Record] }

  type Maintenance =
    | Rest
    | FindTrimChunk({ target: int, search: Search })
    | FindTrimSegment({ target: int, search: Search })
    | ReadForChunk(ChunkBuilder)
    | WriteChunk(Chunk)
    | CheckChunkWrite(Chunk)
    | UpdateManifest({ proposal: Manifest, expected: int })
    | CheckManifestUpdate({ proposal: Manifest, expected: int })
    | Inspect({ upTo: Collection, cursor: int })
    | Delete({ upTo: Collection, cursor: int })
    | CollectChunk({ upTo: Collection, cursor: int })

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
    collection: ScheduledCollection,
    maintenance: Maintenance,
  }

  // A writer that found the log corrupt is Broken, which no run may reach.
  type Session = Claiming(Claim) | Active(Writer) | Stopped | Broken

  type ReaderEnd = Trimmed | Corrupt

  // `end` is the manifest's next chunk when the reader started reading chunks.
  type ReaderPhase =
    | Open
    | Recheck({ segment: int, expected: int, discontinuous: bool })
    | MoreChunks({ chunk: int, expected: int })
    | RecheckChunk(int)
    | SeekChunk({ search: Search, end: int })
    | ReadChunk({ chunk: int, expected: int, end: int })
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
  // writer reported, the highest value each manifest field ever had, and the next chunk and
  // segment floor of the first stored manifest with that next chunk.
  var acked: Set[Record]
  var claims: Set[Claimed]
  var trimmedTo: int
  var highWater: Manifest
  var floorMark: (int, int)

  pure val emptyStore: Store =
    { manifest: NoManifest, version: 0, segments: Map(), chunks: Map(), inflight: Set() }

  pure val noManifest: Manifest = {
    epoch: 0,
    writer: "",
    trimBefore: 0,
    compactedBefore: 0,
    segmentFloor: 1,
    segmentsCollectedBefore: 1,
    chunkFloor: 1,
    nextChunk: 1,
    chunksCollectedBefore: 1,
  }

  pure def max(a: int, b: int): int = if (a > b) a else b

  pure def raise(mark: Manifest, stored: StoredManifest): Manifest = match stored {
    | Stored(m) => {
      epoch: max(mark.epoch, m.epoch),
      writer: m.writer,
      trimBefore: max(mark.trimBefore, m.trimBefore),
      compactedBefore: max(mark.compactedBefore, m.compactedBefore),
      segmentFloor: max(mark.segmentFloor, m.segmentFloor),
      segmentsCollectedBefore: max(mark.segmentsCollectedBefore, m.segmentsCollectedBefore),
      chunkFloor: max(mark.chunkFloor, m.chunkFloor),
      nextChunk: max(mark.nextChunk, m.nextChunk),
      chunksCollectedBefore: max(mark.chunksCollectedBefore, m.chunksCollectedBefore),
    }
    | NoManifest => mark
  }

  pure def markFloor(mark: (int, int), stored: StoredManifest): (int, int) = match stored {
    | Stored(m) => if (m.nextChunk == mark._1) mark else (m.nextChunk, m.segmentFloor)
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
          continueOffsetSearch(w, manifest, search.above, offsetSearch(manifest.segmentFloor, END_OF_LOG))
        else
          writeFence(w, manifest, search.above, end(last))
      | Absent => writeFence(w, manifest, search.above, segmentsFrom(manifest))
    }

  pure def continueOffsetSearch(w: str, manifest: Manifest, fenceAt: int, search: Search): ClaimStep =
    if (searching(search))
      FindNextOffset({ manifest: manifest, fenceAt: fenceAt, search: search })
    else match search.below {
      | Present(lastData) => writeFence(w, manifest, fenceAt, end(lastData))
      | Absent => writeFence(w, manifest, fenceAt, segmentsFrom(manifest))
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
        | Ok => claiming(result._1, claim, continueTailSearch(w, p.proposal, tailSearch(p.proposal.segmentFloor)))
        | _ => claiming(result._1, claim, CheckManifestWrite(p))
      }
    | CheckManifestWrite(p) => match store.manifest {
      | Stored(current) =>
        if (current == p.proposal)
          claiming(store, claim, continueTailSearch(w, p.proposal, tailSearch(p.proposal.segmentFloor)))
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
            collection: NoCollection,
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
    val m = writer.manifest
    val pending = m.segmentsCollectedBefore < m.segmentFloor or m.chunksCollectedBefore < m.chunkFloor
    if (writer.collection == NoCollection and pending)
      { ...writer, collection: Due({ segments: m.segmentFloor, chunks: m.chunkFloor }) }
    else
      writer

  pure def proposeUpdate(writer: Writer, proposal: Manifest): Writer =
    { ...writer, maintenance: UpdateManifest({ proposal: proposal, expected: writer.version }) }

  pure def continueChunkTrim(writer: Writer, target: int, search: Search): Writer =
    if (searching(search))
      { ...writer, maintenance: FindTrimChunk({ target: target, search: search }) }
    else
      proposeUpdate(writer, { ...writer.manifest, trimBefore: target, chunkFloor: search.above })

  // A new segment floor takes a new chunk number, since an earlier attempt to write the next
  // chunk may still land.
  pure def continueSegmentTrim(writer: Writer, target: int, search: Search): Writer =
    val m = writer.manifest
    val nextChunk = if (search.above == m.segmentFloor) m.nextChunk else m.nextChunk + 1
    if (searching(search))
      { ...writer, maintenance: FindTrimSegment({ target: target, search: search }) }
    else
      proposeUpdate(writer, {
        ...m,
        trimBefore: target,
        segmentFloor: search.above,
        chunkFloor: nextChunk,
        nextChunk: nextChunk,
      })

  pure def startCompaction(writer: Writer, end: int): Writer =
    val builder = { cursor: writer.manifest.segmentFloor, end: end, first: NO_OFFSET, next: 0, records: Set() }
    { ...writer, maintenance: ReadForChunk(builder) }

  pure def writeChunk(writer: Writer, builder: ChunkBuilder): Writer =
    val m = writer.manifest
    val chunk = {
      num: m.nextChunk,
      firstSegment: m.segmentFloor,
      endSegment: builder.cursor,
      first: if (builder.first == NO_OFFSET) m.compactedBefore else builder.first,
      count: builder.records.size(),
      records: builder.records,
    }
    { ...writer, maintenance: WriteChunk(chunk) }

  // Replaces the segments that `chunk` holds with it, whichever writer created it.
  pure def chunkWritten(writer: Writer, chunk: Chunk): Writer =
    val m = writer.manifest
    val compactedBefore = if (chunk.count > 0) chunkEnd(chunk) else m.compactedBefore
    proposeUpdate(writer, {
      ...m,
      compactedBefore: compactedBefore,
      segmentFloor: chunk.endSegment,
      chunkFloor: if (compactedBefore > m.trimBefore) m.chunkFloor else chunk.num + 1,
      nextChunk: chunk.num + 1,
    })

  pure def inspect(writer: Writer, upTo: Collection, cursor: int): Writer =
    if (cursor < upTo.segments)
      { ...writer, maintenance: Inspect({ upTo: upTo, cursor: cursor }) }
    else
      deleteChunk(writer, upTo, writer.manifest.chunksCollectedBefore)

  pure def deleteChunk(writer: Writer, upTo: Collection, cursor: int): Writer =
    val m = writer.manifest
    if (cursor < upTo.chunks)
      { ...writer, maintenance: CollectChunk({ upTo: upTo, cursor: cursor }) }
    else if (upTo.segments > m.segmentsCollectedBefore or upTo.chunks > m.chunksCollectedBefore)
      proposeUpdate(writer, {
        ...m,
        segmentsCollectedBefore: max(m.segmentsCollectedBefore, upTo.segments),
        chunksCollectedBefore: max(m.chunksCollectedBefore, upTo.chunks),
      })
    else
      { ...writer, maintenance: Rest }

  pure def manifestUpdated(store: Store, writer: Writer, manifest: Manifest, version: int): Transition =
    val collected = match writer.collection {
      | Due(c) => c.segments <= manifest.segmentsCollectedBefore and c.chunks <= manifest.chunksCollectedBefore
      | NoCollection => true
    }
    val after = scheduleCollection({
      ...writer,
      manifest: manifest,
      version: version,
      collection: if (collected) NoCollection else writer.collection,
      maintenance: Rest,
    })
    val trimmed = if (manifest.trimBefore > writer.manifest.trimBefore) manifest.trimBefore else 0
    { ...active(store, after), trimmedTo: trimmed }

  pure def trimming(writer: Writer): bool = match writer.maintenance {
    | FindTrimChunk(_) => true
    | FindTrimSegment(_) => true
    | UpdateManifest(p) => p.proposal.trimBefore > writer.manifest.trimBefore
    | CheckManifestUpdate(p) => p.proposal.trimBefore > writer.manifest.trimBefore
    | _ => false
  }

  pure def startTrim(writer: Writer): Writer =
    val target = writer.trimRequested
    val m = writer.manifest
    val after = { ...writer, trimRequested: NO_OFFSET }
    if (target <= m.trimBefore)
      after
    else if (target < m.compactedBefore)
      continueChunkTrim(after, target, chunkSearch(m, target))
    else
      continueSegmentTrim(after, target, segmentSearch(m, target))

  // Takes the segment at the builder's cursor, which must continue the segments before it.
  pure def readForChunk(store: Store, writer: Writer, builder: ChunkBuilder): Transition =
    match segmentAt(store, builder.cursor) {
      | Present(segment) =>
        val first = if (builder.first == NO_OFFSET) segment.first else builder.first
        val continues =
          if (builder.first == NO_OFFSET) segment.first <= segmentsFrom(writer.manifest)
          else segment.first == builder.next
        val taken =
          if (isFence(segment)) { ...builder, cursor: builder.cursor + 1 }
          else {
            cursor: builder.cursor + 1,
            end: builder.end,
            first: first,
            next: end(segment),
            records: builder.records.union(records(segment)),
          }
        if (not(isFence(segment)) and not(continues))
          moveTo(store, Stopped)
        else if (taken.cursor < taken.end)
          active(store, { ...writer, maintenance: ReadForChunk(taken) })
        else
          active(store, writeChunk(writer, taken))
      | Absent => moveTo(store, Stopped)
    }

  // `slot` is the object that a trim search probes.
  pure def advanceMaintenance(store: Store, w: str, writer: Writer, slot: int): Transition = match writer.maintenance {
    | FindTrimChunk(t) =>
      match chunkAt(store, slot) {
        | SomeChunk(chunk) =>
          active(store, continueChunkTrim(writer, t.target, observe(t.search, slot, Present(asSegment(chunk)))))
        | NoChunk => moveTo(store, Stopped)
      }
    | FindTrimSegment(t) =>
      active(store, continueSegmentTrim(writer, t.target, observe(t.search, slot, segmentAt(store, slot))))
    | ReadForChunk(builder) => readForChunk(store, writer, builder)
    | WriteChunk(chunk) =>
      val result = apply(store, PutChunk(chunk))
      match result._2 {
        | Ok => active(result._1, chunkWritten(writer, chunk))
        | _ => active(result._1, { ...writer, maintenance: CheckChunkWrite(chunk) })
      }
    | CheckChunkWrite(chunk) => match chunkAt(store, chunk.num) {
      | SomeChunk(found) =>
        if (found.firstSegment == chunk.firstSegment)
          active(store, chunkWritten(writer, found))
        else
          moveTo(store, Broken)
      | NoChunk => moveTo(store, Stopped)
    }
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
    | CollectChunk(d) =>
      val result = apply(store, DeleteChunk(d.cursor))
      active(result._1, deleteChunk(writer, d.upTo, d.cursor + 1))
    | Rest => active(store, writer)
  }

  // ---- Reader, as in reader.rs

  pure def seek(reader: Reader, manifest: Manifest): Reader =
    if (reader.position < manifest.compactedBefore)
      val search = chunkSearch(manifest, reader.position)
      { ...reader, phase: SeekChunk({ search: search, end: manifest.nextChunk }) }
    else
      { ...reader, phase: Seek(segmentSearch(manifest, reader.position)) }

  pure def resume(reader: Reader, manifest: Manifest, phase: ReaderPhase): Reader =
    if (reader.position < manifest.trimBefore)
      { ...reader, phase: Done(Trimmed) }
    else match phase {
      | Recheck(r) =>
        if (r.segment <= manifest.segmentFloor or reader.position < manifest.compactedBefore) seek(reader, manifest)
        else if (r.discontinuous) { ...reader, phase: Done(Corrupt) }
        else { ...reader, phase: Read({ segment: r.segment, expected: r.expected }) }
      | MoreChunks(m) =>
        if (m.chunk < manifest.nextChunk)
          { ...reader, phase: ReadChunk({ chunk: m.chunk, expected: m.expected, end: manifest.nextChunk }) }
        else
          seek(reader, manifest)
      | RecheckChunk(num) =>
        if (num < manifest.chunkFloor) seek(reader, manifest) else { ...reader, phase: Done(Corrupt) }
      | _ => seek(reader, manifest)
    }

  pure def take(reader: Reader, fresh: Set[Record], end: int): Reader = {
    ...reader,
    position: max(reader.position, end),
    delivered: fresh.filter(r => r._1 >= reader.position).fold(reader.delivered, (d, r) => d.put(r._1, r._2)),
  }

  pure def deliver(reader: Reader, segment: Segment): Reader =
    { ...take(reader, records(segment), end(segment)), phase: Read({ segment: segment.slot + 1, expected: end(segment) }) }

  pure def afterChunk(reader: Reader, r: { chunk: int, expected: int, end: int }, expected: int): Reader =
    if (r.chunk + 1 < r.end)
      { ...reader, phase: ReadChunk({ chunk: r.chunk + 1, expected: expected, end: r.end }) }
    else
      { ...reader, phase: MoreChunks({ chunk: r.chunk + 1, expected: expected }) }

  pure def readerProbes(reader: Reader): Set[int] = match reader.phase {
    | SeekChunk(s) => probes(s.search)
    | Seek(search) => probes(search)
    | _ => Set(0)
  }

  // `slot` is the object that a seek probes.
  pure def advanceReader(store: Store, reader: Reader, slot: int): Reader = match reader.phase {
    | SeekChunk(s) =>
      match chunkAt(store, slot) {
        | SomeChunk(chunk) =>
          val after = observe(s.search, slot, Present(asSegment(chunk)))
          if (searching(after))
            { ...reader, phase: SeekChunk({ ...s, search: after }) }
          else if (after.above == s.end)
            { ...reader, phase: Done(Corrupt) }
          else
            { ...reader, phase: ReadChunk({ chunk: after.above, expected: startOffset(after), end: s.end }) }
        | NoChunk => { ...reader, phase: RecheckChunk(slot) }
      }
    | ReadChunk(r) => match chunkAt(store, r.chunk) {
      | SomeChunk(chunk) =>
        if (chunk.count == 0)
          afterChunk(reader, r, r.expected)
        else if (chunk.first > reader.position or (r.expected != NO_OFFSET and r.expected != chunk.first))
          { ...reader, phase: RecheckChunk(r.chunk) }
        else
          afterChunk(take(reader, chunk.records, chunkEnd(chunk)), r, chunkEnd(chunk))
      | NoChunk => { ...reader, phase: RecheckChunk(r.chunk) }
    }
    | Seek(search) =>
      val after = observe(search, slot, segmentAt(store, slot))
      if (searching(after))
        { ...reader, phase: Seek(after) }
      else
        { ...reader, phase: Read({ segment: after.above, expected: startOffset(after) }) }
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
    // The remaining phases read the manifest.
    | _ => match store.manifest {
      | Stored(manifest) => resume(reader, manifest, reader.phase)
      | NoManifest => reader
    }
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
        | WriteChunk(chunk) => Set(PutChunk(chunk))
        | CollectChunk(d) => Set(DeleteChunk(d.cursor))
        | _ => Set()
      }
      commit.union(maintenance)
    | _ => Set()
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
      match writer.collection {
        | Due(upTo) =>
          if (idle and writer.trimRequested == NO_OFFSET)
            Set(inspect(writer, upTo, writer.manifest.segmentsCollectedBefore))
          else
            Set()
        | NoCollection => Set()
      },
      if (COMPACTION and idle and writer.trimRequested == NO_OFFSET)
        (writer.manifest.segmentFloor + 1).to(writer.nextSegment).map(end => startCompaction(writer, end))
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
    if (writer.maintenance == Rest) Set()
    else maintenanceProbes(writer).map(slot => advanceMaintenance(store, w, writer, slot)),
  ).flatten()

  pure def maintenanceProbes(writer: Writer): Set[int] = match writer.maintenance {
    | FindTrimChunk(t) => probes(t.search)
    | FindTrimSegment(t) => probes(t.search)
    | _ => Set(0)
  }

  // A timed-out write is sent again, and the timed-out copy may still land later.
  pure def timeouts(store: Store, session: Session): Set[Transition] =
    val late = pendingWrites(session).filter(write => LATE_WRITES.contains(kind(write)))
    late.map(write => moveTo(send(store, Set(write)), session))

  pure def sessionSteps(store: Store, w: str, session: Session): Set[Transition] = match session {
    | Claiming(claim) => Set(advanceClaim(store, w, claim)).union(timeouts(store, session))
    | Active(writer) =>
      localClosure(w, writer).map(local =>
        storeSteps(store, w, local).union(timeouts(store, Active(local)))
      ).flatten()
    | _ => Set()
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
      floorMark' = markFloor(floorMark, t.store.manifest),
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
      floorMark' = markFloor(floorMark, landed.manifest),
    },
  }

  action readerStep(r: str): bool = all {
    nondet slot = readerProbes(readers.get(r)).oneOf()
    val reader = advanceReader(store, readers.get(r), slot)
    all {
      reader != readers.get(r),
      store' = store,
      sessions' = sessions,
      readers' = readers.set(r, reader),
      acked' = acked,
      claims' = claims,
      trimmedTo' = trimmedTo,
      highWater' = highWater,
      floorMark' = floorMark,
    },
  }

  action init = all {
    store' = emptyStore,
    sessions' = WRITERS.mapBy(_ => Claiming({ step: ReadManifest, lostFenceSlots: 0 })),
    readers' = READERS.mapBy(_ => { position: 0, phase: Open, delivered: Map() }),
    acked' = Set(),
    claims' = Set(),
    trimmedTo' = 0,
    highWater' = noManifest,
    floorMark' = (0, 0),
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
    store.segments.keys().filter(s => s >= manifest.segmentFloor).map(s => store.segments.get(s))

  val liveData: Set[Segment] = liveSegments.filter(s => not(isFence(s)))

  val liveChunkNumbers: Set[int] = manifest.chunkFloor.to(manifest.nextChunk - 1)

  val liveChunks: Set[Chunk] =
    store.chunks.keys().intersect(liveChunkNumbers).map(c => store.chunks.get(c))

  val liveChunkData: Set[Chunk] = liveChunks.filter(c => c.count > 0)

  val liveRecords: Set[Record] =
    val inSegments = liveData.fold(Set(), (acc, s) => acc.union(records(s)))
    val inChunks = liveChunks.fold(Set(), (acc, c) => acc.union(c.records))
    inSegments.union(inChunks).filter(r => r._1 >= manifest.trimBefore)

  // Records of every chunk in the store, live or not.
  val storedChunkRecords: Set[Record] =
    store.chunks.keys().fold(Set(), (acc, c) => acc.union(store.chunks.get(c).records))

  val deliveredRecords: Set[Record] = READERS.fold(Set(), (acc, r) =>
    val reader = readers.get(r)
    acc.union(reader.delivered.keys().map(offset => (offset, reader.delivered.get(offset))))
  )

  pure def oneToOne(records: Set[Record]): bool =
    records.forall(a => records.forall(b => (a._1 == b._1) iff (a._2 == b._2)))

  invariant manifestIsWellFormed = and {
    1 <= manifest.segmentsCollectedBefore,
    manifest.segmentsCollectedBefore <= manifest.segmentFloor,
    1 <= manifest.chunksCollectedBefore,
    manifest.chunksCollectedBefore <= manifest.chunkFloor,
    manifest.chunkFloor <= manifest.nextChunk,
    (manifest.chunkFloor < manifest.nextChunk) iff (manifest.compactedBefore > manifest.trimBefore),
  }

  invariant noWriterFindsTheLogCorrupt = WRITERS.forall(w => sessions.get(w) != Broken)

  invariant segmentsStayWithinLastSlot = store.segments.keys().forall(slot => slot <= LAST_SLOT)

  // 1. Offsets are unique, increasing and without gaps.
  invariant offsetsAreUniqueAndGapless = and {
    liveSegments.forall(s => s.slot == manifest.segmentFloor or store.segments.keys().contains(s.slot - 1)),
    liveData.forall(d =>
      val before = liveData.filter(e => e.slot < d.slot)
      if (before != Set())
        before.exists(e => end(e) == d.first and before.forall(o => o.slot <= e.slot))
      else if (liveChunkData != Set())
        d.first == manifest.compactedBefore
      else
        d.first <= manifest.trimBefore
    ),
    liveData != Set() implies liveData.exists(d => end(d) >= manifest.trimBefore),
    oneToOne(liveRecords),
    oneToOne(acked),
    // A writer starts after every record of an earlier epoch.
    claims.forall(c => acked.forall(r =>
      r._1 >= c.start implies claims.exists(e => e.writer == r._2._1 and e.epoch >= c.epoch)
    )),
  }

  // The live chunks exist, replace consecutive runs of segments up to the segment floor, and hold
  // consecutive offsets up to `compactedBefore`.
  invariant chunksContinueTheLog = and {
    liveChunkNumbers.forall(c => store.chunks.keys().contains(c)),
    liveChunks.forall(c =>
      c.num == manifest.chunkFloor or liveChunks.exists(p => p.num == c.num - 1 and p.endSegment == c.firstSegment)
    ),
    liveChunks.forall(c => c.num == manifest.nextChunk - 1 implies c.endSegment == manifest.segmentFloor),
    liveChunkData.forall(d =>
      val before = liveChunkData.filter(e => e.num < d.num)
      if (before == Set())
        d.first <= manifest.trimBefore
      else
        before.exists(e => chunkEnd(e) == d.first and before.forall(o => o.num <= e.num))
    ),
    liveChunkData.forall(d => chunkEnd(d) <= manifest.compactedBefore),
    liveChunkData != Set() implies liveChunkData.exists(d => chunkEnd(d) == manifest.compactedBefore),
  }

  // The segment floor only changes together with the next chunk, and a chunk at the next chunk
  // number starts at the floor, which lets a writer adopt it.
  invariant chunkNumbersHaveOneFloor = and {
    store.manifest != NoManifest and manifest.nextChunk == floorMark._1 implies manifest.segmentFloor == floorMark._2,
    store.chunks.keys().forall(c => c >= manifest.nextChunk implies
      c == manifest.nextChunk and store.chunks.get(c).firstSegment == manifest.segmentFloor
    ),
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
    manifest.compactedBefore == highWater.compactedBefore,
    manifest.segmentFloor == highWater.segmentFloor,
    manifest.segmentsCollectedBefore == highWater.segmentsCollectedBefore,
    manifest.chunkFloor == highWater.chunkFloor,
    manifest.nextChunk == highWater.nextChunk,
    manifest.chunksCollectedBefore == highWater.chunksCollectedBefore,
    trimmedTo <= manifest.trimBefore,
  }

  // 4. Every reader sees a prefix of the same log.
  invariant readersSeeOneLog = and {
    READERS.forall(r =>
      val reader = readers.get(r)
      reader.delivered.keys() == 0.to(reader.position - 1) and reader.phase != Done(Corrupt)
    ),
    oneToOne(acked.union(deliveredRecords).union(storedChunkRecords)),
    deliveredRecords.filter(r => r._1 >= manifest.trimBefore).subseteq(liveRecords),
  }

  // ---- Observations, which show that the checks above cover the hard cases

  observation readerPassesLostClaim = liveData.exists(d =>
    val fenced = liveSegments.exists(f => f.slot == d.slot - 1 and isFence(f) and f.epoch < d.epoch)
    fenced and READERS.exists(r => readers.get(r).position >= end(d))
  )

  observation readerIsTrimmed = READERS.exists(r => readers.get(r).phase == Done(Trimmed))

  observation trimmedSegmentsAreCollected = manifest.segmentsCollectedBefore > 1

  observation lateWriteRestoresCollectedSegment =
    store.segments.keys().exists(s => s < manifest.segmentsCollectedBefore and not(isFence(store.segments.get(s))))

  observation batchMovesPastLostClaim = liveData.exists(d =>
    liveSegments.exists(f => f.slot == d.slot - 1 and isFence(f) and f.epoch < d.epoch and f.writer != d.writer)
  )

  observation staleFenceInLiveLog = liveSegments.exists(f =>
    val before = liveData.filter(d => d.slot < f.slot)
    isFence(f) and f.first != before.fold(segmentsFrom(manifest), (offset, d) => max(offset, end(d)))
  )

  observation readerReadsChunksThenSegments = READERS.exists(r =>
    val reader = readers.get(r)
    liveChunkData.exists(c => c.first == 0) and liveData.exists(d => reader.position >= end(d))
  )

  observation compactedSegmentsAreCollected =
    manifest.segmentsCollectedBefore > 1 and manifest.compactedBefore > manifest.trimBefore

  observation trimSkipsAChunkNumber = manifest.nextChunk > 1 and not(store.chunks.keys().contains(manifest.nextChunk - 1))

  observation chunkInDeadNumber = store.chunks.keys().exists(c => c < manifest.chunkFloor)
}

module writers {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set("manifest", "segment", "chunk", "delete"),
    COMPACTION = false,
    ANY_PROBE_ORDER = false,
  ).*
}

module readers {
  import fencelog(
    APPENDS = Map("a" -> 2, "b" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    ANY_PROBE_ORDER = false,
  ).*
}

module claims {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 0, "c" -> 0, "d" -> 0),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    ANY_PROBE_ORDER = false,
  ).*
}

module compaction {
  import fencelog(
    APPENDS = Map("a" -> 2),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set("manifest", "chunk"),
    COMPACTION = true,
    ANY_PROBE_ORDER = false,
  ).*
}

module compactedReads {
  import fencelog(
    APPENDS = Map("a" -> 2),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = true,
    ANY_PROBE_ORDER = false,
  ).*
}

module seeks {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    ANY_PROBE_ORDER = true,
  ).*
}

module compactedSeeks {
  import fencelog(
    APPENDS = Map("a" -> 2),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = true,
    ANY_PROBE_ORDER = true,
  ).*
}
