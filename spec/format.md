# Format and protocol

Format version 3. The reference implementation is [`fencelog-core`](../crates/fencelog-core), and [protocol.qnt](protocol.qnt) models it.

## Objects

A log lives under a root path:

```
{root}/manifest
{root}/segments/00000000000000000001
{root}/segments/00000000000000000002
{root}/chunks/00000000000000000001
```

Segments hold records as they are committed. Chunks hold the records of runs of segments that compaction replaced. Segment and chunk numbers start at 1 and are written as 20 zero-padded digits. Writers and readers use GET (with byte ranges), PUT with `If-None-Match: *`, PUT with `If-Match`, and DELETE. They never list objects. Only a [sweep](#sweeping-orphans) does.

Integers are little-endian. Checksums are CRC-32C.

## Manifest

The first claim creates the manifest with `If-None-Match: *`. Claims, trims, compaction and deletions then replace it with `If-Match` on the version they read.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLMF` |
| 2 | format_version | `3` |
| 16 | log_id | Random, fixed when the log is created |
| 8 | epoch | Starts at 1, incremented by every claim |
| 16 | writer_id | Writer of the latest claim |
| 8 | trim_before | First live offset |
| 8 | compacted_before | Live records below it are in chunks |
| 8 | segment_floor | Readers never read segments below it, whose records are trimmed or compacted |
| 8 | segments_collected_before | Every data segment below it was deleted, and only [orphans](#sweeping-orphans) are there again |
| 8 | chunk_floor | First live chunk. Every chunk below it ends at or before `trim_before` |
| 8 | next_chunk | Chunk that compaction writes next |
| 8 | chunks_collected_before | Every chunk below it was deleted, and only orphans are there again |
| 4 | pipeline_depth | At least the pipeline depth of every writer that may still have segment writes in flight |
| 4 | crc | Over all bytes before it |

`1 <= segments_collected_before <= segment_floor` and `1 <= chunks_collected_before <= chunk_floor <= next_chunk` always hold. Live chunks exist, meaning `chunk_floor < next_chunk`, exactly when `compacted_before > trim_before`. Live records below `compacted_before` are in the chunks from `chunk_floor` up to `next_chunk`, and the rest are in the segments from `segment_floor` on.

## Segment

A segment is created once with `If-None-Match: *` and never changed.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLSG` |
| 2 | format_version | `3` |
| 16 | log_id | Must match the manifest |
| 8 | segment | Must match the object name |
| 8 | epoch | Epoch of the writer |
| 16 | writer_id | Writer of the segment |
| 8 | first_offset | Offset of the first record. Not reliable in a fence |
| 4 | record_count | `0` for a fence |
| 4 | depends_on | Slots right before it whose writes were in flight when it was written. `0` for a fence |
| 4 | crc | Over the 70 header bytes before it |

Exactly `record_count` records follow the header, each `[len: u32][crc: u32][len bytes]`, with nothing after the last one.

A segment is at most 64 MiB (67,108,864 bytes) including its header, so a record holds at most 67,108,782 bytes. Readers reject longer segments. The bound keeps every segment far below the single-PUT limit of each supported store and bounds what a reader holds in memory.

Offsets have no gaps: each data segment that counts starts where the previous one ends. A fence's `first_offset` may be stale, so the protocol never reads offsets from fences.

## Counting segments

A writer keeps up to its pipeline depth of segment writes in flight. A data segment counts, meaning that its records are part of the log, if each of the `depends_on` slots right before it holds a data segment of the same writer. Slots below `segment_floor` count as such for any writer. Fences never count.

A data segment that does not count is stale. One of the writes it depended on lost its slot to a fence, and its records come again in later segments, or its writer was fenced. A stale segment always starts past the end of the segments before it that count, since its offsets include the records of the write that lost its slot. A search by offset therefore never passes the segment that holds the offset, though it may stop early at a stale segment.

Whether a segment counts follows from the segments before it, so readers decide it in slot order. A reader that starts at a slot other than the floor first reads the headers of the slots the segment there depends on.

The segment floor always holds a segment that counts or directly follows one, except at slot 1. A stale segment never directly follows a segment that counts, so letting slots below the floor count never lets a stale segment count.

## Chunk

A chunk is created once with `If-None-Match: *` and never changed.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLCK` |
| 2 | format_version | `3` |
| 16 | log_id | Must match the manifest |
| 8 | chunk | Must match the object name |
| 8 | first_segment | First segment it replaces |
| 8 | end_segment | Segment after the last one it replaces |
| 8 | first_offset | Offset of the first record |
| 4 | record_count | `0` if it replaces only fences |
| 4 | crc | Over the 58 header bytes before it |

The records of the data segments it replaces follow the header in order, encoded as in segments. A chunk is at most 64 MiB including its header, like a segment. Its header is shorter than a segment header, so the records of any segment fit in one chunk.

The live chunks replace consecutive runs of segments, and the last one ends at `segment_floor`. A chunk holds the records of the segments that count. Each live chunk with records starts where the previous one ends, and the last one ends at `compacted_before`.

## Claim

1. Read the manifest and write it back with `epoch + 1`, the new `writer_id`, and the larger of its `pipeline_depth` and the claim's own.
2. Find the first empty slot. Probe segment headers from `segment_floor`, doubling the step until a segment is missing, then bisect. This finds an empty slot right after a segment, or at the floor. An earlier empty slot can only be among the slots that segment depends on, since its writer saw every slot before them filled, so the claim reads those headers too.
3. Find where the log ends: the end of the last segment before the empty slot that counts. If there is none at or after `segment_floor`, it is `trim_before` or `compacted_before`, whichever is larger.
4. Create a fence (a segment with zero records) in the empty slot. If the slot is taken, find it again:
   - A segment from a newer epoch means a newer claim won, and the claim fails as fenced.
   - An earlier writer that keeps committing can keep taking the slot. After a configured number of taken slots, the claim fails as contended.
5. Create fences in the following slots up to the `pipeline_depth` that step 1 read, counting the first fence. Earlier writers may still write these slots, and nothing they write there counts, since it depends on the first fence's slot. A slot that holds a segment from a newer epoch fails the claim as fenced.
6. Read the manifest again. The claim succeeds only if the epoch is still the one from step 1.

The new writer starts after the fences. No earlier writer can write a slot after them, so stale segments of earlier writers never follow segments of the new writer.

## Commit

A writer keeps up to its pipeline depth of segment writes in flight, each to the next slot, with `depends_on` set to the number of writes still in flight before it. A batch is written once it fills the configured segment size, or once a configured time has passed since its first record and since the previous commit, and takes as many of the oldest waiting records as fit, and at least one. A segment is acknowledged once it and every segment before it are stored.

- On `412`, it reads the header in that slot:
  - The header it wrote: an earlier attempt succeeded.
  - A fence from a lower epoch: a claim that lost to this one placed it. The write lost its slot, and every later write in flight is void, since those segments depend on the slot. Once all writes in flight have finished, the writer writes the batches of the lost and void writes again, in order, starting with `depends_on` of zero.
  - Anything else: the writer is fenced.
- On a timeout or `5xx`, it sends the same bytes again.

Every request has a timeout. A request that timed out may still take effect later, and the checks above handle that.

On `412`, a manifest write is checked by reading the manifest and comparing it with the bytes written. If it differs but still has the writer's epoch, an earlier write by the same writer took effect late. Only that writer changes the manifest within its epoch, so it adopts the manifest and continues. Every manifest write of a writer sets `pipeline_depth` to its own, since the claim fenced every slot that earlier writers could still write.

## Trim and deletion

A trim to an offset at or below `compacted_before` searches the live chunks and writes the first chunk that ends after the offset to `chunk_floor`. A trim to a larger offset finds the segment that counts and holds the record before the offset, searching from `segment_floor` and then reading headers forward, as readers do. It writes that segment to `segment_floor`, or the slot after it if the segment ends at the offset. No chunk stays live, so `chunk_floor` becomes `next_chunk`. If `segment_floor` moved, the trim also increments `next_chunk`, for the reason given under [compaction](#compaction). Either trim writes the offset to `trim_before`.

After a grace period, the writer deletes every segment in `[segments_collected_before, segment_floor)` except fences and every chunk in `[chunks_collected_before, chunk_floor)`, then advances both bounds.

A trim, compaction or deletion that keeps failing does not stop the writer, and commits continue. The writer abandons the operation and retries after a pause. A failed trim is reported to its caller. Compaction and deletion are retried.

## Compaction

Compaction replaces a run of segments that starts at `segment_floor` with chunk `next_chunk`. It runs once the writer has acknowledged a segment at least the configured number of slots after `segment_floor`.

1. Read the segments in order from `segment_floor`. Skip fences and stale segments, and check that each segment that counts continues the previous one. Stop right after the first segment that counts at or past the configured number of slots, or right before a segment that counts and would make the chunk longer than the configured size, unless the chunk has no records yet.
2. Create the chunk, with `first_segment` set to `segment_floor` and `end_segment` to the first segment it does not hold.
   - On `412`, read the chunk header. If it starts at `segment_floor`, an earlier attempt of this or an earlier writer built it from the same segments, and the writer uses it instead of its own.
   - Anything else means the log is corrupt.
3. Write the manifest with `next_chunk + 1`, `segment_floor` set to the chunk's `end_segment`, and `compacted_before` set to the chunk's end offset if it holds records. If no chunk was live and this one holds no records, `chunk_floor` moves past it.
4. The replaced segments are deleted like trimmed ones.

Only a newer writer changes the segments between `segment_floor` and a writer's tail, so a missing segment or a gap in step 1 means the writer is fenced.

`segment_floor` only changes together with `next_chunk`. Every manifest with the same `next_chunk` therefore has the same `segment_floor`, and a chunk found at `next_chunk` starts at that floor and holds the records of the segments after it, whoever built it. A trim that moves `segment_floor` increments `next_chunk` to keep this true: an attempt to write the previous chunk, built from the old floor, may still land, and it then lands below `chunk_floor`, where readers never look.

## Reading

1. Read the manifest and reject offsets below `trim_before`.
2. Below `compacted_before`, search the live chunks for the start chunk and read chunks in order. After the last chunk the manifest lists, read the manifest again, since compaction may have added chunks meanwhile.
3. From `compacted_before` on, search from `segment_floor` for the start segment. The search steps over fences.
4. Read segments in order and skip fences and stale segments, as described under [counting segments](#counting-segments).
5. At a missing segment, poll with backoff and re-read the manifest from time to time.

Searches for an offset read one header per probe and may probe in any order, which only changes how many requests they take. A search ends once it reads the header of the object holding the offset, or once it has read both neighbours of where reading starts. Readers and trims estimate which object holds the offset, as if records were spread evenly between the offsets they know, starting from `trim_before`, `compacted_before` and the headers read so far. An estimate that fails to halve the objects left is followed by a gallop or bisection probe, so an estimated search takes at most about twice the probes of one that only gallops and bisects.

The reader fails with `Trimmed` when the manifest shows that a trim passed it. It also checks the manifest when a data segment starts after its position or does not continue the previous data segment, and when a chunk is missing or does not continue the previous chunk. Only a trim explains a missing or discontinuous chunk. A search that started from an older manifest may probe a chunk that a trim has since deleted, and the reader then searches again from the current manifest.

A reader that reads segments more than the grace period behind compaction may find them deleted. It waits at the missing segment until it re-reads the manifest, and then continues from the chunks. It may also find a failed claim's fence in place of a deleted segment, step over it and reach a data segment that starts after its position. The manifest then shows its position below `compacted_before`, and it continues from the chunks as well.

## Safety of deletion

Deleting a segment makes its slot writable again, and a paused writer may write it later. Two rules keep such late writes out of the log:

- A writer only writes slots after its last acknowledged commit and within its pipeline depth of it. The claim that replaced it fenced every one of those slots that was still empty. Fences are never deleted, so a late write gets `412` and the writer learns it is fenced.
- A claim can pause between its manifest write and its fence while a newer writer trims and deletes. Its tail search may then take a deleted slot for free and fence it. Step 6 of the claim catches this, because the epoch has moved on.

A deleted slot can therefore only be written again by a failed claim's fence or by a delayed retry of the segment's original bytes. The writer never deletes a slot it still writes, since the segment floor never passes its first write in flight. Such a copy stays below `segment_floor`, where only readers that were already past the floor look, until a [sweep](#sweeping-orphans) deletes it. A fence holds no records, so such a reader only sees a gap after it and checks the manifest.

Compacted segments are deleted like trimmed ones, so the same holds for them. A deleted chunk can be created again by a delayed retry or by a writer that was fenced while compacting. Its number is below `chunk_floor`, where readers never look, until a sweep deletes it.

A failed claim's fence can still enter the live log: if the log was trimmed to its end and another failed claim refilled a deleted slot, the next one can fence the trim segment with a copied offset. The fence holds no records and its offset is never read, so the log is unchanged.

Safety does not depend on timing. The grace period only gives slow readers time to finish trimmed segments.

## Sweeping orphans

An orphan is a data segment below `segments_collected_before` or a chunk below `chunks_collected_before`. A late write created it again after the writer deleted it, as described above. It is not part of the log, and it takes up storage until a sweep deletes it.

1. Read the manifest.
2. List the segments. Each one below `segments_collected_before` that is longer than a segment header is an orphan. A fence is exactly as long as a header, and a data segment is longer.
3. List the chunks. Each one below `chunks_collected_before` is an orphan.
4. Delete the orphans.

A sweep needs no claim, so it may run in any process at any time, alongside writers, readers and other sweeps. The collected bounds only grow, so its orphans stay below the bounds of every later manifest. Below them, a slot holds nothing, a fence that was never deleted, or what [safety of deletion](#safety-of-deletion) lets into a deleted slot: the segment's original bytes or a failed claim's fence. A fence that was never deleted stands in a slot that never held a data segment, so a sweep never lists a data segment there and keeps the fence. The sweep does not read a slot again before deleting it, so its delete may remove a failed claim's fence that took the slot after another delete. Deleting the original bytes or such a fence leaves the slot as its first deletion did, so the argument above still holds.

Fences are never deleted, so each sweep lists them all.

## Invariants

1. Offsets are unique, increasing and without gaps.
2. An acknowledged append stays in the log at its offset until it is trimmed.
3. A fenced writer never commits or trims.
4. Every reader sees a prefix of the same log.
