// Model of the Fencelog protocol, following the state machines in fencelog-core step by step.
//
// Every store request is one atomic step. A write of a kind in LATE_WRITES may also time out,
// after which the writer retries while the timed-out copy stays in flight and may land at any
// point.
// A process may pause at any point or stop for good, which also covers crashes, and nothing
// depends on time. Compaction may replace any run of segments that starts at the segment floor
// and ends at or right after a segment that counts, which covers every chunk size. A sweep lists
// each orphan at any point and deletes it at any later point, which covers every order of pages
// and deletes.
module fencelog {
  // How many records each writer session appends.
  const APPENDS: str -> int
  // Segment writes each writer session keeps in flight at most.
  const DEPTH: str -> int
  const READERS: Set[str]
  const MAX_FENCE_ATTEMPTS: int
  // Kinds of writes that may time out and land later: "manifest", "segment", "chunk" and "delete".
  const LATE_WRITES: Set[str]
  // Whether writers compact segments into chunks.
  const COMPACTION: bool
  // Whether sweeps delete orphans.
  const SWEEPS: bool
  // Whether reader and trim searches may probe any slot they have left, instead of only galloping
  // and bisecting. Each probe then branches, so only small configurations can afford it.
  const ANY_PROBE_ORDER: bool

  pure val WRITERS = APPENDS.keys()

  pure val MAX_DEPTH = WRITERS.fold(1, (deepest, w) => max(deepest, DEPTH.get(w)))

  // No segment is ever written past this slot. Each claim fences at most MAX_FENCE_ATTEMPTS slots
  // and the MAX_DEPTH - 1 slots after the last one, and each batch takes one slot. A claim's
  // fence may void up to MAX_DEPTH - 1 writes in flight, which take a slot again.
  pure val CLAIM_SLOTS = WRITERS.size() * (MAX_FENCE_ATTEMPTS + MAX_DEPTH - 1)
  pure val LAST_SLOT =
    WRITERS.fold(0, (slots, w) => slots + APPENDS.get(w)) + CLAIM_SLOTS * MAX_DEPTH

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
    pipelineDepth: int,
  }

  type StoredManifest = NoManifest | Stored(Manifest)

  // A segment holds records `batch` to `batch + count - 1` of its writer, at offsets from
  // `first`. Everything except `batch` is the segment header.
  type Segment = { slot: int, epoch: int, writer: str, first: int, count: int, batch: int, dependsOn: int }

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
    a.dependsOn == b.dependsOn,
  }

  pure def records(segment: Segment): Set[Record] =
    0.to(segment.count - 1).map(i => (segment.first + i, (segment.writer, segment.batch + i)))

  // A chunk holds the records of the segments from `firstSegment` up to `endSegment`, at offsets
  // from `first`.
  type Chunk = { num: int, firstSegment: int, endSegment: int, first: int, count: int, records: Set[Record] }

  pure def chunkEnd(chunk: Chunk): int = chunk.first + chunk.count

  // A chunk as the segment search sees it.
  pure def asSegment(chunk: Chunk): Segment =
    { slot: chunk.num, epoch: 0, writer: "", first: chunk.first, count: chunk.count, batch: 0, dependsOn: 0 }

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
    // A sweep's deletes, apart from writers' deletes of the same objects, which may also be in
    // flight.
    | SweepSegment(int)
    | SweepChunk(int)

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
    | SweepSegment(_) => "sweep"
    | SweepChunk(_) => "sweep"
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
    | DeleteSegment(slot) => (withoutSegment(store, slot), Ok)
    | SweepSegment(slot) => (withoutSegment(store, slot), Ok)
    | PutChunk(chunk) =>
      if (store.chunks.keys().contains(chunk.num))
        (store, Conflict)
      else
        ({ ...store, chunks: store.chunks.put(chunk.num, chunk) }, Ok)
    | DeleteChunk(num) => (withoutChunk(store, num), Ok)
    | SweepChunk(num) => (withoutChunk(store, num), Ok)
  }

  pure def withoutSegment(store: Store, slot: int): Store =
    val kept = store.segments.keys().exclude(Set(slot))
    { ...store, segments: kept.mapBy(s => store.segments.get(s)) }

  pure def withoutChunk(store: Store, num: int): Store =
    val kept = store.chunks.keys().exclude(Set(num))
    { ...store, chunks: kept.mapBy(c => store.chunks.get(c)) }

  pure def segmentAt(store: Store, slot: int): MaybeSegment =
    if (store.segments.keys().contains(slot)) Present(store.segments.get(slot)) else Absent

  type MaybeChunk = NoChunk | SomeChunk(Chunk)

  pure def chunkAt(store: Store, num: int): MaybeChunk =
    if (store.chunks.keys().contains(num)) SomeChunk(store.chunks.get(num)) else NoChunk

  // ---- Which segments count, as in counting.rs

  // The data segments of one writer right before a slot. `Floor` is the segment floor, below which
  // every slot counts as a data segment of any writer, and `Cut` follows a fence or an empty slot.
  type Run = Floor | Of({ writer: str, len: int }) | Cut | Unknown

  pure val UNBOUNDED = 1000

  pure def counts(prior: Run, segment: Segment): bool =
    not(isFence(segment)) and (segment.dependsOn == 0 or match prior {
      | Floor => true
      | Of(r) => r.writer == segment.writer and r.len >= segment.dependsOn
      | _ => false
    })

  pure def runAfter(prior: Run, found: MaybeSegment): Run = match found {
    | Present(segment) =>
      if (isFence(segment)) Cut
      else match prior {
        | Floor => Of({ writer: segment.writer, len: UNBOUNDED })
        | Of(r) => if (r.writer == segment.writer) Of({ ...r, len: r.len + 1 }) else Of({ writer: segment.writer, len: 1 })
        | _ => Of({ writer: segment.writer, len: 1 })
      }
    | Absent => Cut
  }

  // Segment headers a process has read, by slot.
  type Headers = int -> MaybeSegment

  // The run before `segment` from the slots it depends on, or the first of them that is unread
  // (`unread`) or empty (`empty`), each 0 if there is none.
  type Window = { prior: Run, unread: int, empty: int }

  pure def runBefore(headers: Headers, floor: int, segment: Segment): Window =
    val start = segment.slot - segment.dependsOn
    val init = { prior: if (start < floor) Floor else Cut, unread: 0, empty: 0 }
    range(max(start, floor), segment.slot).foldl(init, (window, slot) =>
      if (window.unread > 0 or window.empty > 0) window
      else if (not(headers.keys().contains(slot))) { ...window, unread: slot }
      else match headers.get(slot) {
        | Absent => { ...window, empty: slot }
        | Present(segment) => { ...window, prior: runAfter(window.prior, Present(segment)) }
      }
    )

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

  // A claim fences `fenceAt`, the first empty slot, and the `window - 1` slots after it. The log
  // it takes over ends at `start`.
  type Tail = { fenceAt: int, window: int, start: int }

  type ClaimStep =
    | ReadManifest
    // Writes the manifest, or reads it after a failed write if `checking`.
    | WriteManifest(ManifestWrite)
    | FindTail({ manifest: Manifest, search: Search })
    | Locate({ manifest: Manifest, empty: int, reading: int })
    // Writes the fence into `slot`, or reads the slot after a conflict if `checking`. The first
    // fence goes into `fencing.fenceAt`, and the rest of the window follows.
    | Fence({ manifest: Manifest, fencing: Tail, slot: int, checking: bool })
    | Confirm({ manifest: Manifest, fencing: Tail })

  // `window` is the pipeline depth of the manifest the claim replaced.
  type Claim = { step: ClaimStep, lostFenceSlots: int, window: int, headers: Headers }

  type WriteState = Writing | CheckingOwner | StoredWrite | LostWrite

  type SegmentWrite = { segment: Segment, state: WriteState }

  // The records of a segment whose write was void, written again in a new slot.
  type Batch = { first: int, count: int, batch: int }

  // Data segments and chunks below these are deleted once the grace period has passed.
  type Collection = { segments: int, chunks: int }

  type ScheduledCollection = NoCollection | Due(Collection)

  // The records of the counting segments from the segment floor up to `cursor`. `first` is
  // NO_OFFSET until a counting segment was read.
  type ChunkBuilder = {
    cursor: int,
    prior: Run,
    first: int,
    next: int,
    records: Set[Record],
  }

  type Maintenance =
    | Rest
    // Searches the live chunks if `inChunks`, else the segments.
    | FindTrim({ target: int, search: Search, inChunks: bool })
    | FindTrimHolder({ target: int, cursor: int, prior: Run, headers: Headers })
    | ReadForChunk(ChunkBuilder)
    // Writes the chunk or manifest, or reads it after a failed write if `checking`.
    | WriteChunk({ chunk: Chunk, checking: bool })
    | UpdateManifest(ManifestWrite)
    | Inspect({ upTo: Collection, cursor: int })
    | Delete({ upTo: Collection, cursor: int })
    | CollectChunk({ upTo: Collection, cursor: int })

  // `appended` records were appended, and the first `batched` of them were handed to commits.
  // `pipeline` holds the segment writes from the first one not acknowledged, and `rewrites` the
  // segments of void writes. `lastCommit` is the slot of the last acknowledged segment, or 0.
  type Writer = {
    manifest: Manifest,
    version: int,
    depth: int,
    nextSegment: int,
    durable: int,
    lastCommit: int,
    appended: int,
    batched: int,
    pipeline: List[SegmentWrite],
    rewrites: List[Batch],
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
    | Recheck({ segment: int, expected: int, prior: Run, discontinuous: bool })
    | MoreChunks({ chunk: int, expected: int })
    | RecheckChunk(int)
    | SeekChunk({ search: Search, end: int })
    | ReadChunk({ chunk: int, expected: int, end: int })
    | Seek(Search)
    | Read({ segment: int, expected: int, prior: Run, floor: int })
    | Verify({ segment: Segment, expected: int, floor: int, headers: Headers })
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
    pipelineDepth: 1,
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
      pipelineDepth: m.pipelineDepth,
    }
    | NoManifest => mark
  }

  pure def markFloor(mark: (int, int), stored: StoredManifest): (int, int) = match stored {
    | Stored(m) => if (m.nextChunk == mark._1) mark else (m.nextChunk, m.segmentFloor)
    | NoManifest => mark
  }

  // A successful claim: its writer, epoch, first fence, window and first offset.
  type Claimed = { writer: str, epoch: int, fence: int, window: int, start: int }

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

  pure def propose(w: str, claim: Claim, current: Manifest, version: int): Claim = {
    ...claim,
    window: current.pipelineDepth,
    step: WriteManifest({
      proposal: { ...current, epoch: current.epoch + 1, writer: w, pipelineDepth: max(current.pipelineDepth, DEPTH.get(w)) },
      expected: version,
      checking: false,
    }),
  }

  pure def createLog(w: str): ClaimStep =
    WriteManifest({ proposal: { ...noManifest, epoch: 1, writer: w, pipelineDepth: DEPTH.get(w) }, expected: 0, checking: false })

  type ManifestWrite = { proposal: Manifest, expected: int, checking: bool }

  // A tail search from the floor always probes first.
  pure def findTail(manifest: Manifest): ClaimStep =
    FindTail({ manifest: manifest, search: tailSearch(manifest.segmentFloor) })

  pure def continueTailSearch(w: str, claim: Claim, manifest: Manifest, search: Search): Session =
    if (searching(search))
      Claiming({ ...claim, step: FindTail({ manifest: manifest, search: search }) })
    else
      locate(w, claim, manifest, search.above)

  // As locate_tail in claim.rs: the first empty slot is among those the segment before `empty`
  // depends on, or `empty`, and the log ends with the last segment before it that counts.
  type Located = ReadSlot(int) | LostSlots | Found(Tail)

  pure def locateTail(headers: Headers, manifest: Manifest, empty: int, window: int): Located =
    val floor = manifest.segmentFloor
    val firstEmpty =
      if (empty <= floor) { read: 0, slot: empty }
      else match headers.get(empty - 1) {
        | Present(last) =>
          range(max(floor, last.slot - last.dependsOn), last.slot).foldl({ read: 0, slot: empty }, (acc, slot) =>
            if (acc.read > 0 or acc.slot < empty) acc
            else if (not(headers.keys().contains(slot))) { ...acc, read: slot }
            else if (headers.get(slot) == Absent) { ...acc, slot: slot }
            else acc
          )
        | Absent => { read: 0, slot: empty }
      }
    val fenceAt = firstEmpty.slot
    // Walks back from the first empty slot to the last segment that counts.
    val walk = range(0, fenceAt - floor).foldl({ read: 0, lost: false, start: NO_OFFSET }, (acc, i) =>
      val slot = fenceAt - 1 - i
      if (acc.read > 0 or acc.lost or acc.start != NO_OFFSET) acc
      else if (not(headers.keys().contains(slot))) { ...acc, read: slot }
      else match headers.get(slot) {
        | Absent => { ...acc, lost: true }
        | Present(segment) =>
          if (isFence(segment)) acc
          else
            val window = runBefore(headers, floor, segment)
            if (window.unread > 0) { ...acc, read: window.unread }
            else if (window.empty > 0) { ...acc, lost: true }
            else if (counts(window.prior, segment)) { ...acc, start: end(segment) }
            else acc
      }
    )
    if (firstEmpty.read > 0) ReadSlot(firstEmpty.read)
    else if (walk.read > 0) ReadSlot(walk.read)
    else if (walk.lost) LostSlots
    else Found({ fenceAt: fenceAt, window: window, start: if (walk.start == NO_OFFSET) segmentsFrom(manifest) else walk.start })

  pure def fenceFor(w: str, manifest: Manifest, fencing: Tail, slot: int): Segment =
    { slot: slot, epoch: manifest.epoch, writer: w, first: fencing.start, count: 0, batch: 0, dependsOn: 0 }

  // An empty slot before the first one means that a newer writer collected segments.
  pure def locate(w: str, claim: Claim, manifest: Manifest, empty: int): Session =
    match locateTail(claim.headers, manifest, empty, claim.window) {
      | ReadSlot(slot) => Claiming({ ...claim, step: Locate({ manifest: manifest, empty: empty, reading: slot }) })
      | LostSlots => Stopped
      | Found(fencing) => Claiming({ ...claim, step: Fence({ manifest: manifest, fencing: fencing, slot: fencing.fenceAt, checking: false }) })
    }

  // Fences the next slot of the window, or confirms the claim after the window.
  pure def fenceWindow(w: str, claim: Claim, manifest: Manifest, fencing: Tail, slot: int): Session =
    if (slot >= fencing.fenceAt + fencing.window)
      Claiming({ ...claim, step: Confirm({ manifest: manifest, fencing: fencing }) })
    else
      Claiming({ ...claim, step: Fence({ manifest: manifest, fencing: fencing, slot: slot, checking: false }) })

  pure def readHeader(store: Store, claim: Claim, slot: int): Claim =
    { ...claim, headers: claim.headers.put(slot, segmentAt(store, slot)) }

  pure def advanceClaim(store: Store, w: str, claim: Claim): Transition = match claim.step {
    | ReadManifest => match store.manifest {
      | Stored(current) => moveTo(store, Claiming(propose(w, claim, current, store.version)))
      | NoManifest => claiming(store, claim, createLog(w))
    }
    | WriteManifest(p) =>
      if (not(p.checking))
        val result = apply(store, PutManifest({ body: p.proposal, expected: p.expected }))
        if (result._2 == Ok) claiming(result._1, claim, findTail(p.proposal))
        else claiming(result._1, claim, WriteManifest({ ...p, checking: true }))
      else match store.manifest {
      | Stored(current) =>
        if (current == p.proposal)
          claiming(store, claim, findTail(p.proposal))
        else if (current.epoch >= p.proposal.epoch)
          moveTo(store, Stopped)
        else
          moveTo(store, Claiming(propose(w, claim, current, store.version)))
      // A create that conflicted while the manifest was missing is sent again.
      | NoManifest =>
        if (p.expected == 0) claiming(store, claim, WriteManifest({ ...p, checking: false }))
        else moveTo(store, Stopped)
    }
    | FindTail(s) =>
      val slot = probe(s.search)
      val search = observe(s.search, slot, segmentAt(store, slot))
      moveTo(store, continueTailSearch(w, readHeader(store, claim, slot), s.manifest, search))
    | Locate(l) =>
      moveTo(store, locate(w, readHeader(store, claim, l.reading), l.manifest, l.empty))
    | Fence(f) =>
      val fence = fenceFor(w, f.manifest, f.fencing, f.slot)
      val first = f.slot == f.fencing.fenceAt
      if (not(f.checking))
        val result = apply(store, PutSegment(fence))
        if (result._2 == Ok) moveTo(result._1, fenceWindow(w, claim, f.manifest, f.fencing, f.slot + 1))
        else claiming(result._1, claim, Fence({ ...f, checking: true }))
      else match segmentAt(store, f.slot) {
        | Present(found) =>
          if (sameHeader(found, fence))
            moveTo(store, fenceWindow(w, claim, f.manifest, f.fencing, f.slot + 1))
          else if (found.epoch > f.manifest.epoch)
            moveTo(store, Stopped)
          // An earlier writer's late segment write in the window is fenced by the first fence.
          else if (not(first))
            moveTo(store, fenceWindow(w, claim, f.manifest, f.fencing, f.slot + 1))
          else if (claim.lostFenceSlots + 1 >= MAX_FENCE_ATTEMPTS)
            moveTo(store, Stopped)
          else
            val search = observe(tailSearch(f.slot), f.slot, Present(found))
            val lost = { ...claim, lostFenceSlots: claim.lostFenceSlots + 1, headers: Map(f.slot -> Present(found)) }
            claiming(store, lost, FindTail({ manifest: f.manifest, search: search }))
        // The fence conflicted while the slot was empty, so it is sent again.
        | Absent => claiming(store, claim, Fence({ ...f, checking: false }))
      }
    | Confirm(c) => match store.manifest {
      | Stored(current) =>
        if (current.epoch == c.manifest.epoch and current.writer == w)
          val writer = scheduleCollection({
            manifest: current,
            version: store.version,
            depth: DEPTH.get(w),
            nextSegment: c.fencing.fenceAt + c.fencing.window,
            durable: c.fencing.start,
            lastCommit: 0,
            appended: 0,
            batched: 0,
            pipeline: List(),
            rewrites: List(),
            trimRequested: NO_OFFSET,
            collection: NoCollection,
            maintenance: Rest,
          })
          val claimed = { writer: w, epoch: current.epoch, fence: c.fencing.fenceAt, window: c.fencing.window, start: c.fencing.start }
          { ...moveTo(store, Active(writer)), claims: Set(claimed) }
        else
          moveTo(store, Stopped)
      | NoManifest => moveTo(store, Stopped)
    }
  }

  // ---- Writer, as in writer.rs

  pure def active(store: Store, writer: Writer): Transition = moveTo(store, Active(writer))

  pure def hasLostWrite(writer: Writer): bool =
    writer.pipeline.select(write => write.state == LostWrite).length() > 0

  pure def canWrite(w: str, writer: Writer): bool =
    writer.pipeline.length() < DEPTH.get(w) and not(hasLostWrite(writer))

  // A new segment write depends on every write in flight, since any of them may lose its slot.
  pure def writeSegment(w: str, writer: Writer, first: int, count: int, batch: int): Writer =
    val segment = {
      slot: writer.nextSegment,
      epoch: writer.manifest.epoch,
      writer: w,
      first: first,
      count: count,
      batch: batch,
      dependsOn: writer.pipeline.length(),
    }
    { ...writer, nextSegment: writer.nextSegment + 1, pipeline: writer.pipeline.append({ segment: segment, state: Writing }) }

  // Void writes are written again before any new batch.
  pure def startCommit(w: str, writer: Writer): Writer =
    if (writer.rewrites.length() > 0)
      val again = writer.rewrites.head()
      writeSegment(w, { ...writer, rewrites: writer.rewrites.tail() }, again.first, again.count, again.batch)
    else
      val first =
        if (writer.pipeline.length() == 0) writer.durable
        else end(writer.pipeline.nth(writer.pipeline.length() - 1).segment)
      writeSegment(w, { ...writer, batched: writer.appended }, first, writer.appended - writer.batched, writer.batched)

  // Acknowledges the stored writes at the front of the pipeline. Once the front write lost its
  // slot and every later write finished, their segments are written again.
  pure def settle(store: Store, writer: Writer): Transition =
    val stored = writer.pipeline.foldl(0, (n, write) =>
      if (n == writer.pipeline.length()) n
      else if (writer.pipeline.nth(n).state == StoredWrite) n + 1
      else n
    )
    val done = writer.pipeline.slice(0, stored)
    val acknowledged =
      if (stored == 0) writer
      else
        val last = done.nth(stored - 1).segment
        { ...writer, durable: end(last), lastCommit: last.slot, pipeline: writer.pipeline.slice(stored, writer.pipeline.length()) }
    val open = acknowledged.pipeline
    val drained = open.length() > 0 and open.head().state == LostWrite and
      open.select(write => write.state == Writing or write.state == CheckingOwner).length() == 0
    val after =
      if (drained)
        { ...acknowledged, pipeline: List(), rewrites: open.foldl(List(), (batches, write) =>
          batches.append({ first: write.segment.first, count: write.segment.count, batch: write.segment.batch })
        ).concat(acknowledged.rewrites) }
      else
        acknowledged
    { ...active(store, after), acked: done.foldl(Set(), (gathered, write) => gathered.union(records(write.segment))) }

  pure def withState(writer: Writer, index: int, state: WriteState): Writer =
    { ...writer, pipeline: writer.pipeline.replaceAt(index, { ...writer.pipeline.nth(index), state: state }) }

  // The outcome of one step of a segment write, before the writer settles it.
  type WriteStep = { store: Store, writer: Writer, stopped: bool }

  pure def stepWrite(store: Store, writer: Writer, index: int): WriteStep =
    val write = writer.pipeline.nth(index)
    match write.state {
      | Writing =>
        val result = apply(store, PutSegment(write.segment))
        val state = if (result._2 == Ok) StoredWrite else CheckingOwner
        { store: result._1, writer: withState(writer, index, state), stopped: false }
      | CheckingOwner => match segmentAt(store, write.segment.slot) {
        | Present(found) =>
          if (sameHeader(found, write.segment))
            { store: store, writer: withState(writer, index, StoredWrite), stopped: false }
          else if (isFence(found) and found.epoch < writer.manifest.epoch)
            { store: store, writer: withState(writer, index, LostWrite), stopped: false }
          else
            { store: store, writer: writer, stopped: true }
        // The write conflicted while the slot was empty, so it is sent again.
        | Absent => { store: store, writer: withState(writer, index, Writing), stopped: false }
      }
      | _ => { store: store, writer: writer, stopped: false }
    }

  pure def advanceWrite(store: Store, writer: Writer, index: int): Transition =
    val step = stepWrite(store, writer, index)
    if (step.stopped) moveTo(step.store, Stopped) else settle(step.store, step.writer)

  pure def openWrites(writer: Writer): Set[int] =
    writer.pipeline.indices().filter(i =>
      val state = writer.pipeline.nth(i).state
      state == Writing or state == CheckingOwner
    )

  pure def scheduleCollection(writer: Writer): Writer =
    val m = writer.manifest
    val pending = m.segmentsCollectedBefore < m.segmentFloor or m.chunksCollectedBefore < m.chunkFloor
    if (writer.collection == NoCollection and pending)
      { ...writer, collection: Due({ segments: m.segmentFloor, chunks: m.chunkFloor }) }
    else
      writer

  // Older writers' segment writes are all fenced, so only this writer's pipeline depth matters
  // to the next claim.
  pure def proposeUpdate(writer: Writer, proposal: Manifest): Writer = {
    ...writer,
    maintenance: UpdateManifest({ proposal: { ...proposal, pipelineDepth: writer.depth }, expected: writer.version, checking: false }),
  }

  pure def continueChunkTrim(writer: Writer, target: int, search: Search): Writer =
    if (searching(search))
      { ...writer, maintenance: FindTrim({ target: target, search: search, inChunks: true }) }
    else
      proposeUpdate(writer, { ...writer.manifest, trimBefore: target, chunkFloor: search.above })

  // Searches for the segment that holds the last trimmed record.
  pure def continueSegmentTrim(writer: Writer, target: int, search: Search): Writer =
    if (searching(search))
      { ...writer, maintenance: FindTrim({ target: target, search: search, inChunks: false }) }
    else
      val prior = if (search.above == writer.manifest.segmentFloor) Floor else Unknown
      { ...writer, maintenance: FindTrimHolder({ target: target, cursor: search.above, prior: prior, headers: Map() }) }

  // As HolderScan in counting.rs: the slot to read next, the holder, or a missing slot.
  type Scan = { read: int, holder: int, missing: bool, cursor: int, prior: Run }

  pure def scanForHolder(headers: Headers, floor: int, offset: int, cursor: int, prior: Run): Scan =
    range(0, LAST_SLOT + 1).foldl({ read: 0, holder: 0, missing: false, cursor: cursor, prior: prior }, (scan, _) =>
      if (scan.read > 0 or scan.holder > 0 or scan.missing) scan
      else if (not(headers.keys().contains(scan.cursor))) { ...scan, read: scan.cursor }
      else match headers.get(scan.cursor) {
        | Absent => { ...scan, missing: true }
        | Present(header) =>
          val window = if (scan.prior == Unknown) runBefore(headers, floor, header) else { prior: scan.prior, unread: 0, empty: 0 }
          if (window.unread > 0) { ...scan, read: window.unread }
          else if (window.empty > 0) { ...scan, missing: true }
          else if (counts(window.prior, header) and end(header) > offset) { ...scan, holder: scan.cursor }
          else { ...scan, cursor: scan.cursor + 1, prior: runAfter(window.prior, Present(header)) }
      }
    )

  // The floor moves to the holder, or right after it if it ends at the target. A new floor takes
  // a new chunk number, since an earlier attempt to write the next chunk may still land.
  pure def continueHolderScan(store: Store, writer: Writer, t: { target: int, cursor: int, prior: Run, headers: Headers }): Transition =
    val m = writer.manifest
    val scan = scanForHolder(t.headers, m.segmentFloor, t.target - 1, t.cursor, t.prior)
    if (scan.missing)
      moveTo(store, Stopped)
    else if (scan.read > 0)
      val headers = t.headers.put(scan.read, segmentAt(store, scan.read))
      active(store, { ...writer, maintenance: FindTrimHolder({ ...t, cursor: scan.cursor, prior: scan.prior, headers: headers }) })
    else
      val holder = t.headers.get(scan.holder)
      val floor = match holder { | Present(h) => if (end(h) == t.target) h.slot + 1 else h.slot | Absent => 0 }
      val nextChunk = if (floor == m.segmentFloor) m.nextChunk else m.nextChunk + 1
      active(store, proposeUpdate(writer, {
        ...m,
        trimBefore: t.target,
        segmentFloor: floor,
        chunkFloor: nextChunk,
        nextChunk: nextChunk,
      }))

  pure def startCompaction(writer: Writer): Writer =
    val builder = {
      cursor: writer.manifest.segmentFloor,
      prior: Floor,
      first: NO_OFFSET,
      next: 0,
      records: Set(),
    }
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
    { ...writer, maintenance: WriteChunk({ chunk: chunk, checking: false }) }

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
    | FindTrim(_) => true
    | FindTrimHolder(_) => true
    | UpdateManifest(p) => p.proposal.trimBefore > writer.manifest.trimBefore
    | _ => false
  }

  pure def startTrim(writer: Writer): Writer =
    val target = writer.trimRequested
    val m = writer.manifest
    val after = { ...writer, trimRequested: NO_OFFSET }
    if (target <= m.trimBefore)
      after
    else if (target <= m.compactedBefore)
      continueChunkTrim(after, target, chunkSearch(m, target))
    else
      continueSegmentTrim(after, target, segmentSearch(m, target - 1))

  // Takes the segment at the builder's cursor if it counts, which must then continue the counting
  // segments before it. The chunk may end right before or right after any counting segment up to
  // the last acknowledged one.
  pure def readForChunk(store: Store, writer: Writer, builder: ChunkBuilder): Set[Transition] =
    match segmentAt(store, builder.cursor) {
      | Present(segment) =>
        val passed = { ...builder, cursor: builder.cursor + 1, prior: runAfter(builder.prior, Present(segment)) }
        if (not(counts(builder.prior, segment)))
          Set(active(store, { ...writer, maintenance: ReadForChunk(passed) }))
        else
          val continues =
            if (builder.first == NO_OFFSET) segment.first <= segmentsFrom(writer.manifest)
            else segment.first == builder.next
          val taken = {
            ...passed,
            first: if (builder.first == NO_OFFSET) segment.first else builder.first,
            next: end(segment),
            records: builder.records.union(records(segment)),
          }
          val endBefore = when(builder.records != Set(), active(store, writeChunk(writer, builder)))
          if (not(continues))
            endBefore.union(Set(moveTo(store, Stopped)))
          else
            Set(
              endBefore,
              Set(active(store, writeChunk(writer, taken))),
              when(builder.cursor < writer.lastCommit, active(store, { ...writer, maintenance: ReadForChunk(taken) })),
            ).flatten()
      | Absent => Set(moveTo(store, Stopped))
    }

  // `slot` is the object that a trim search probes. Compaction reads in readForChunk instead.
  pure def advanceMaintenance(store: Store, w: str, writer: Writer, slot: int): Transition = match writer.maintenance {
    | FindTrim(t) =>
      if (t.inChunks) match chunkAt(store, slot) {
        | SomeChunk(chunk) =>
          active(store, continueChunkTrim(writer, t.target, observe(t.search, slot, Present(asSegment(chunk)))))
        | NoChunk => moveTo(store, Stopped)
      }
      else
        active(store, continueSegmentTrim(writer, t.target, observe(t.search, slot, segmentAt(store, slot))))
    | FindTrimHolder(t) => continueHolderScan(store, writer, t)
    | WriteChunk(c) =>
      if (not(c.checking))
        val result = apply(store, PutChunk(c.chunk))
        if (result._2 == Ok) active(result._1, chunkWritten(writer, c.chunk))
        else active(result._1, { ...writer, maintenance: WriteChunk({ ...c, checking: true }) })
      else match chunkAt(store, c.chunk.num) {
      | SomeChunk(found) =>
        if (found.firstSegment == c.chunk.firstSegment)
          active(store, chunkWritten(writer, found))
        else
          moveTo(store, Broken)
      // The chunk write conflicted while the chunk was missing, and compaction starts over.
      | NoChunk => active(store, { ...writer, maintenance: Rest })
    }
    | UpdateManifest(p) =>
      if (not(p.checking))
        val result = apply(store, PutManifest({ body: p.proposal, expected: p.expected }))
        if (result._2 == Ok) manifestUpdated(result._1, writer, p.proposal, result._1.version)
        else active(result._1, { ...writer, maintenance: UpdateManifest({ ...p, checking: true }) })
      else match store.manifest {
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
    | _ => active(store, writer)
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
        else { ...reader, phase: Read({ segment: r.segment, expected: r.expected, prior: r.prior, floor: manifest.segmentFloor }) }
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

  // Only a segment that counts delivers records.
  pure def classify(reader: Reader, segment: Segment, expected: int, prior: Run, floor: int): Reader =
    val following = { segment: segment.slot + 1, expected: expected, prior: runAfter(prior, Present(segment)), floor: floor }
    if (not(counts(prior, segment)))
      { ...reader, phase: Read(following) }
    else if (segment.first > reader.position or (expected != NO_OFFSET and expected != segment.first))
      { ...reader, phase: Recheck({ segment: segment.slot, expected: expected, prior: prior, discontinuous: true }) }
    else
      { ...take(reader, records(segment), end(segment)), phase: Read({ ...following, expected: end(segment) }) }

  // Classifies `segment` once the run before it is known. Otherwise reads the slots it depends
  // on, one per step, or waits at the first empty one.
  pure def verify(reader: Reader, segment: Segment, expected: int, prior: Run, floor: int, headers: Headers): Reader =
    val window =
      if (prior != Unknown) { prior: prior, unread: 0, empty: 0 }
      else if (segment.dependsOn == 0) { prior: Cut, unread: 0, empty: 0 }
      else runBefore(headers, floor, segment)
    if (window.unread > 0)
      { ...reader, phase: Verify({ segment: segment, expected: expected, floor: floor, headers: headers }) }
    else if (window.empty > 0)
      { ...reader, phase: Read({ segment: window.empty, expected: expected, prior: Unknown, floor: floor }) }
    else
      classify(reader, segment, expected, window.prior, floor)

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
        val prior = if (after.above == after.floor) Floor else Unknown
        { ...reader, phase: Read({ segment: after.above, expected: NO_OFFSET, prior: prior, floor: after.floor }) }
    | Read(r) => match segmentAt(store, r.segment) {
      | Present(segment) =>
        verify(reader, segment, r.expected, r.prior, r.floor, Map())
      | Absent => { ...reader, phase: Recheck({ segment: r.segment, expected: r.expected, prior: r.prior, discontinuous: false }) }
    }
    | Verify(v) =>
      val reading = runBefore(v.headers, v.floor, v.segment).unread
      verify(reader, v.segment, v.expected, Unknown, v.floor, v.headers.put(reading, segmentAt(store, reading)))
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

  pure def pendingWrites(w: str, session: Session): Set[Write] = match session {
    | Claiming(claim) => match claim.step {
      | WriteManifest(p) => if (p.checking) Set() else Set(PutManifest({ body: p.proposal, expected: p.expected }))
      | Fence(f) => if (f.checking) Set() else Set(PutSegment(fenceFor(w, f.manifest, f.fencing, f.slot)))
      | _ => Set()
    }
    | Active(writer) =>
      val commit = writer.pipeline.select(write => write.state == Writing).foldl(Set(), (writes, write) =>
        writes.union(Set(PutSegment(write.segment)))
      )
      val maintenance = match writer.maintenance {
        | UpdateManifest(p) => if (p.checking) Set() else Set(PutManifest({ body: p.proposal, expected: p.expected }))
        | Delete(d) => Set(DeleteSegment(d.cursor))
        | WriteChunk(c) => if (c.checking) Set() else Set(PutChunk(c.chunk))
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
    // Compaction reads up to an acknowledged segment, which counts.
    val canCompact = COMPACTION and idle and writer.trimRequested == NO_OFFSET and writer.lastCommit >= writer.manifest.segmentFloor
    Set(
      if (writer.appended < APPENDS.get(w)) Set({ ...writer, appended: writer.appended + 1 }) else Set(),
      if (canWrite(w, writer) and (writer.rewrites.length() > 0 or writer.appended > writer.batched))
        Set(startCommit(w, writer))
      else
        Set(),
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
      if (canCompact) Set(startCompaction(writer)) else Set(),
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
    openWrites(writer).map(index => advanceWrite(store, writer, index)),
    maintenanceSteps(store, w, writer),
  ).flatten()

  pure def maintenanceSteps(store: Store, w: str, writer: Writer): Set[Transition] = match writer.maintenance {
    | Rest => Set()
    | FindTrim(t) => probes(t.search).map(slot => advanceMaintenance(store, w, writer, slot))
    | ReadForChunk(builder) => readForChunk(store, writer, builder)
    | _ => Set(advanceMaintenance(store, w, writer, 0))
  }

  // A timed-out write is sent again, and the timed-out copy may still land later.
  pure def timeouts(store: Store, w: str, session: Session): Set[Transition] =
    val late = pendingWrites(w, session).filter(write => LATE_WRITES.contains(kind(write)))
    late.map(write => moveTo(send(store, Set(write)), session))

  pure def sessionSteps(store: Store, w: str, session: Session): Set[Transition] = match session {
    | Claiming(claim) => Set(advanceClaim(store, w, claim)).union(timeouts(store, w, session))
    | Active(writer) =>
      localClosure(w, writer).map(local =>
        storeSteps(store, w, local).union(timeouts(store, w, Active(local)))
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

  // Orphans are the data segments and chunks below the collected bounds. A sweep lists them,
  // reading the manifest first, and deletes each without checking it again.
  val sweepDeletes: Set[Write] = Set(
    store.segments.keys()
      .filter(s => s < manifest.segmentsCollectedBefore and not(isFence(store.segments.get(s))))
      .map(s => SweepSegment(s)),
    store.chunks.keys().filter(c => c < manifest.chunksCollectedBefore).map(c => SweepChunk(c)),
  ).flatten().exclude(store.inflight)

  action sweepListsOrphan: bool = all {
    SWEEPS,
    sweepDeletes != Set(),
    nondet delete = sweepDeletes.oneOf()
    all {
      store' = { ...store, inflight: store.inflight.union(Set(delete)) },
      sessions' = sessions,
      readers' = readers,
      acked' = acked,
      claims' = claims,
      trimmedTo' = trimmedTo,
      highWater' = highWater,
      floorMark' = floorMark,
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
    sessions' = WRITERS.mapBy(_ => Claiming({ step: ReadManifest, lostFenceSlots: 0, window: 1, headers: Map() })),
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
    sweepListsOrphan,
    nondet r = READERS.oneOf()
    readerStep(r),
  }

  // ---- Invariants

  val manifest: Manifest = match store.manifest { | Stored(m) => m | NoManifest => noManifest }

  val liveSegments: Set[Segment] =
    store.segments.keys().filter(s => s >= manifest.segmentFloor).map(s => store.segments.get(s))

  val liveData: Set[Segment] = liveSegments.filter(s => not(isFence(s)))

  // The rule from the format spec, read straight off the store.
  pure def countsInStore(store: Store, floor: int, segment: Segment): bool =
    not(isFence(segment)) and max(floor, segment.slot - segment.dependsOn).to(segment.slot - 1).forall(slot =>
      match segmentAt(store, slot) {
        | Present(before) => not(isFence(before)) and before.writer == segment.writer
        | Absent => false
      }
    )

  val liveCounting: Set[Segment] = liveData.filter(d => countsInStore(store, manifest.segmentFloor, d))

  val liveStale: Set[Segment] = liveData.exclude(liveCounting)

  val liveChunkNumbers: Set[int] = manifest.chunkFloor.to(manifest.nextChunk - 1)

  val liveChunks: Set[Chunk] =
    store.chunks.keys().intersect(liveChunkNumbers).map(c => store.chunks.get(c))

  val liveChunkData: Set[Chunk] = liveChunks.filter(c => c.count > 0)

  val liveRecords: Set[Record] =
    val inSegments = liveCounting.fold(Set(), (acc, s) => acc.union(records(s)))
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

  // 1. Offsets are unique, increasing and without gaps. Every slot before a segment that counts
  // holds a segment, and a data segment that does not count starts past the log before it, so
  // that a search by offset never passes the segment that holds the offset.
  invariant offsetsAreUniqueAndGapless = and {
    liveCounting.forall(d => manifest.segmentFloor.to(d.slot - 1).forall(slot => store.segments.keys().contains(slot))),
    liveStale.forall(s =>
      liveCounting.forall(d => d.slot < s.slot implies end(d) < s.first) and
      (liveChunkData != Set() implies manifest.compactedBefore < s.first)
    ),
    liveCounting.forall(d =>
      val before = liveCounting.filter(e => e.slot < d.slot)
      if (before != Set())
        before.exists(e => end(e) == d.first and before.forall(o => o.slot <= e.slot))
      else if (liveChunkData != Set())
        d.first == manifest.compactedBefore
      else
        d.first <= manifest.trimBefore
    ),
    liveCounting != Set() implies liveCounting.exists(d => end(d) >= manifest.trimBefore),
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
    liveCounting.forall(d => claims.forall(c => c.epoch > d.epoch implies d.slot < c.fence)),
    liveCounting.forall(d => liveSegments.forall(s => s.slot < d.slot implies s.epoch <= d.epoch)),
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

  observation readerPassesLostClaim = liveCounting.exists(d =>
    val fenced = liveSegments.exists(f => f.slot == d.slot - 1 and isFence(f) and f.epoch < d.epoch)
    fenced and READERS.exists(r => readers.get(r).position >= end(d))
  )

  observation readerIsTrimmed = READERS.exists(r => readers.get(r).phase == Done(Trimmed))

  observation trimmedSegmentsAreCollected = manifest.segmentsCollectedBefore > 1

  observation lateWriteRestoresCollectedSegment =
    store.segments.keys().exists(s => s < manifest.segmentsCollectedBefore and not(isFence(store.segments.get(s))))

  observation batchMovesPastLostClaim = liveCounting.exists(d =>
    liveSegments.exists(f => f.slot == d.slot - 1 and isFence(f) and f.epoch < d.epoch and f.writer != d.writer)
  )

  observation staleFenceInLiveLog = liveSegments.exists(f =>
    val before = liveCounting.filter(d => d.slot < f.slot)
    isFence(f) and f.first != before.fold(segmentsFrom(manifest), (offset, d) => max(offset, end(d)))
  )

  observation readerReadsChunksThenSegments = READERS.exists(r =>
    val reader = readers.get(r)
    liveChunkData.exists(c => c.first == 0) and liveCounting.exists(d => reader.position >= end(d))
  )

  observation compactedSegmentsAreCollected =
    manifest.segmentsCollectedBefore > 1 and manifest.compactedBefore > manifest.trimBefore

  observation trimSkipsAChunkNumber = manifest.nextChunk > 1 and not(store.chunks.keys().contains(manifest.nextChunk - 1))

  observation chunkInDeadNumber = store.chunks.keys().exists(c => c < manifest.chunkFloor)

  observation pipelinedSegmentCounts = liveCounting.exists(d => d.dependsOn > 0)

  observation staleSegmentInLiveLog = liveStale != Set()

  observation readerPassesStaleSegment = liveStale.exists(s =>
    READERS.exists(r => liveCounting.exists(d => d.slot > s.slot and readers.get(r).position >= end(d)))
  )

  observation chunkSkipsStaleSegment = store.chunks.keys().exists(c =>
    val chunk = store.chunks.get(c)
    store.segments.keys().exists(s =>
      val segment = store.segments.get(s)
      s >= chunk.firstSegment and s < chunk.endSegment and not(isFence(segment)) and
        not(countsInStore(store, chunk.firstSegment, segment))
    )
  )

  observation writerRewritesVoidWrites = WRITERS.exists(w => match sessions.get(w) {
    | Active(writer) => writer.rewrites.length() > 0
    | _ => false
  })

  observation claimFencesAWindow = claims.exists(c => c.window > 1)

  pure def sweeps(store: Store, slot: int): bool = store.inflight.contains(SweepSegment(slot))

  observation sweepDeletesOrphanSegment = store.segments.keys().exists(s =>
    sweeps(store, s) and not(isFence(store.segments.get(s)))
  )

  observation sweepDeletesOrphanChunk = store.chunks.keys().exists(c => store.inflight.contains(SweepChunk(c)))

  // A sweep listed a data segment, which was deleted, and a failed claim's fence took the slot.
  observation sweepDeletesLateFence = store.segments.keys().exists(s =>
    sweeps(store, s) and isFence(store.segments.get(s))
  )
}

// The only configuration where segment writes land late. Elsewhere a late segment write acts like a
// slow writer, except in a collected slot. Sweeps only find orphans after late writes.
module writers {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 1),
    DEPTH = Map("a" -> 1, "b" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set("manifest", "segment", "chunk", "delete"),
    COMPACTION = false,
    SWEEPS = true,
    ANY_PROBE_ORDER = false,
  ).*
}

module readers {
  import fencelog(
    APPENDS = Map("a" -> 2, "b" -> 1),
    DEPTH = Map("a" -> 1, "b" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    SWEEPS = false,
    ANY_PROBE_ORDER = false,
  ).*
}

module claims {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 0, "c" -> 0, "d" -> 0),
    DEPTH = Map("a" -> 1, "b" -> 1, "c" -> 1, "d" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    SWEEPS = false,
    ANY_PROBE_ORDER = false,
  ).*
}

module compaction {
  import fencelog(
    APPENDS = Map("a" -> 2),
    DEPTH = Map("a" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set("manifest", "chunk"),
    COMPACTION = true,
    SWEEPS = true,
    ANY_PROBE_ORDER = false,
  ).*
}

module compactedReads {
  import fencelog(
    APPENDS = Map("a" -> 2),
    DEPTH = Map("a" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = true,
    SWEEPS = false,
    ANY_PROBE_ORDER = false,
  ).*
}

module seeks {
  import fencelog(
    APPENDS = Map("a" -> 1, "b" -> 1),
    DEPTH = Map("a" -> 1, "b" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    SWEEPS = false,
    ANY_PROBE_ORDER = true,
  ).*
}

module compactedSeeks {
  import fencelog(
    APPENDS = Map("a" -> 2),
    DEPTH = Map("a" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = true,
    SWEEPS = false,
    ANY_PROBE_ORDER = true,
  ).*
}

module pipelinedReads {
  import fencelog(
    APPENDS = Map("a" -> 2, "b" -> 1),
    DEPTH = Map("a" -> 2, "b" -> 1),
    READERS = Set("r"),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    SWEEPS = false,
    ANY_PROBE_ORDER = false,
  ).*
}

// b appends nothing, but its fence lands inside a's pipeline, so a writes its void batches again
// after a stale segment that compaction has to pass.
module pipelinedCompaction {
  import fencelog(
    APPENDS = Map("a" -> 2, "b" -> 0),
    DEPTH = Map("a" -> 2, "b" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = true,
    SWEEPS = false,
    ANY_PROBE_ORDER = false,
  ).*
}

// Catches a claim that fences only its first slot, which lets a stale segment follow the new
// writer's segments. Too large for TLC, so only `just spec-sim` runs it.
module wideWindow {
  import fencelog(
    APPENDS = Map("a" -> 3, "b" -> 2),
    DEPTH = Map("a" -> 3, "b" -> 1),
    READERS = Set(),
    MAX_FENCE_ATTEMPTS = 2,
    LATE_WRITES = Set(),
    COMPACTION = false,
    SWEEPS = false,
    ANY_PROBE_ORDER = false,
  ).*
}
