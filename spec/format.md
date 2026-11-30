# Format and protocol

Format version 2. The reference implementation is [`fencelog-core`](../crates/fencelog-core), and [protocol.qnt](protocol.qnt) models it.

## Objects

A log lives under a root path:

```
{root}/manifest
{root}/segments/00000000000000000001
{root}/segments/00000000000000000002
{root}/chunks/00000000000000000001
```

Segments hold records as they are committed. Chunks hold the records of runs of segments that compaction replaced. Segment and chunk numbers start at 1 and are written as 20 zero-padded digits. The protocol uses GET (with byte ranges), PUT with `If-None-Match: *`, PUT with `If-Match`, and DELETE. It never lists objects.

Integers are little-endian. Checksums are CRC-32C.

## Manifest

The first claim creates the manifest with `If-None-Match: *`. Claims, trims, compaction and deletions then replace it with `If-Match` on the version they read.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLMF` |
| 2 | format_version | `2` |
| 16 | log_id | Random, fixed when the log is created |
| 8 | epoch | Starts at 1, incremented by every claim |
| 16 | writer_id | Writer of the latest claim |
| 8 | trim_before | First live offset |
| 8 | compacted_before | Live records below it are in chunks |
| 8 | segment_floor | Readers never read segments below it, whose records are trimmed or compacted |
| 8 | segments_collected_before | Every data segment below it is deleted |
| 8 | chunk_floor | First live chunk. Every chunk below it ends at or before `trim_before` |
| 8 | next_chunk | Chunk that compaction writes next |
| 8 | chunks_collected_before | Every chunk below it is deleted |
| 4 | crc | Over all bytes before it |

`1 <= segments_collected_before <= segment_floor` and `1 <= chunks_collected_before <= chunk_floor <= next_chunk` always hold. Live chunks exist, meaning `chunk_floor < next_chunk`, exactly when `compacted_before > trim_before`. Live records below `compacted_before` are in the chunks from `chunk_floor` up to `next_chunk`, and the rest are in the segments from `segment_floor` on.

## Segment

A segment is created once with `If-None-Match: *` and never changed.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLSG` |
| 2 | format_version | `1` |
| 16 | log_id | Must match the manifest |
| 8 | segment | Must match the object name |
| 8 | epoch | Epoch of the writer |
| 16 | writer_id | Writer of the segment |
| 8 | first_offset | Offset of the first record. Not reliable in a fence |
| 4 | record_count | `0` for a fence |
| 4 | crc | Over the 66 header bytes before it |

Exactly `record_count` records follow the header, each `[len: u32][crc: u32][len bytes]`, with nothing after the last one.

A segment is at most 64 MiB (67,108,864 bytes) including its header, so a record holds at most 67,108,786 bytes. Readers reject longer segments. The bound keeps every segment far below the single-PUT limit of each supported store and bounds what a reader holds in memory.

Offsets have no gaps: each data segment starts where the previous data segment ends. A fence's `first_offset` may be stale, so the protocol never reads offsets from fences.

## Chunk

A chunk is created once with `If-None-Match: *` and never changed.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLCK` |
| 2 | format_version | `2` |
| 16 | log_id | Must match the manifest |
| 8 | chunk | Must match the object name |
| 8 | first_segment | First segment it replaces |
| 8 | end_segment | Segment after the last one it replaces |
| 8 | first_offset | Offset of the first record |
| 4 | record_count | `0` if it replaces only fences |
| 4 | crc | Over the 58 header bytes before it |

The records of the data segments it replaces follow the header in order, encoded as in segments. A chunk is at most 64 MiB including its header, like a segment. Its header is shorter than a segment header, so the records of any segment fit in one chunk.

The live chunks replace consecutive runs of segments, and the last one ends at `segment_floor`. Each live chunk with records starts where the previous one ends, and the last one ends at `compacted_before`.

## Claim

1. Read the manifest and write it back with `epoch + 1` and the new `writer_id`.
2. Find the tail. Probe segment headers from `segment_floor`, doubling the step until a segment is missing, then bisect. The next offset is the end of the last data segment at or after `segment_floor`. If there is none, it is `trim_before` or `compacted_before`, whichever is larger.
3. Create a fence (a segment with zero records) right after the tail. If the slot is taken, find the tail again:
   - A segment from a newer epoch means a newer claim won, and the claim fails as fenced.
   - An earlier writer that keeps committing can keep taking the slot. After a configured number of taken slots, the claim fails as contended.
4. Read the manifest again. The claim succeeds only if the epoch is still the one from step 1.

## Commit

A writer has one segment write in flight. It commits a batch by creating the segment after its last one. Records appended meanwhile wait for the next commit, which takes as many of the oldest as fit in the configured segment size, and at least one.

- On `412`, it reads the header in that slot:
  - The header it wrote: an earlier attempt succeeded.
  - A fence from a lower epoch: a claim that lost to this one placed it, and the batch moves to the next slot.
  - Anything else: the writer is fenced.
- On a timeout or `5xx`, it sends the same bytes again.

Every request has a timeout. A request that timed out may still take effect later, and the checks above handle that.

On `412`, a manifest write is checked by reading the manifest and comparing it with the bytes written. If it differs but still has the writer's epoch, an earlier write by the same writer took effect late. Only that writer changes the manifest within its epoch, so it adopts the manifest and continues.

## Trim and deletion

A trim to an offset below `compacted_before` searches the live chunks and writes the first chunk that ends after the offset to `chunk_floor`. A trim to a larger offset searches the segments from `segment_floor`, as readers do, and writes the result to `segment_floor`. No chunk stays live, so `chunk_floor` becomes `next_chunk`. If `segment_floor` moved, the trim also increments `next_chunk`, for the reason given under [compaction](#compaction). Either trim writes the offset to `trim_before`.

After a grace period, the writer deletes every segment in `[segments_collected_before, segment_floor)` except fences and every chunk in `[chunks_collected_before, chunk_floor)`, then advances both bounds.

A trim, compaction or deletion that keeps failing does not stop the writer, and commits continue. The writer abandons the operation and retries after a pause. A failed trim is reported to its caller. Compaction and deletion are retried.

## Compaction

Compaction replaces a run of segments that starts at `segment_floor` with chunk `next_chunk`. It runs once the writer has committed a configured number of segments from `segment_floor` on.

1. Read the segments in order from `segment_floor`, up to the configured number. Skip fences, and check that each data segment continues the previous one. Stop before a data segment that would make the chunk longer than the configured size, unless the chunk has no records yet.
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
4. Read segments in order and skip fences.
5. At a missing segment, poll with backoff and re-read the manifest from time to time.

Searches for an offset read one header per probe and may probe in any order, which only changes how many requests they take. A search ends once it reads the header of the object holding the offset, or once it has read both neighbours of where reading starts. Readers and trims estimate which object holds the offset, as if records were spread evenly between the offsets they know, starting from `trim_before`, `compacted_before` and the headers read so far. An estimate that fails to halve the objects left is followed by a gallop or bisection probe, so an estimated search takes at most about twice the probes of one that only gallops and bisects.

The reader fails with `Trimmed` when the manifest shows that a trim passed it. It also checks the manifest when a data segment starts after its position or does not continue the previous data segment, and when a chunk is missing or does not continue the previous chunk. Only a trim explains a missing or discontinuous chunk. A search that started from an older manifest may probe a chunk that a trim has since deleted, and the reader then searches again from the current manifest.

A reader that reads segments more than the grace period behind compaction may find them deleted. It waits at the missing segment until it re-reads the manifest, and then continues from the chunks. It may also find a failed claim's fence in place of a deleted segment, step over it and reach a data segment that starts after its position. The manifest then shows its position below `compacted_before`, and it continues from the chunks as well.

## Safety of deletion

Deleting a segment makes its slot writable again, and a paused writer may write it later. Two rules keep such late writes out of the log:

- A writer always writes the slot after its own last commit. If another writer took that slot, it holds the fence of the claim that replaced the first writer. Fences are never deleted, so the late write gets `412` and the writer learns it is fenced.
- A claim can pause between its manifest write and its fence while a newer writer trims and deletes. Its tail search may then take a deleted slot for free and fence it. Step 4 of the claim catches this, because the epoch has moved on.

A deleted slot can therefore only be written again by a failed claim's fence or by a delayed retry of the segment's original bytes. Such a copy stays below `segment_floor`, where only readers that were already past the floor look, and is never deleted, so it remains as an orphan object. A fence holds no records, so such a reader only sees a gap after it and checks the manifest.

Compacted segments are deleted like trimmed ones, so the same holds for them. A deleted chunk can be created again by a delayed retry or by a writer that was fenced while compacting. Its number is below `chunk_floor`, where readers never look, so it also remains as an orphan.

A failed claim's fence can still enter the live log: if the log was trimmed to its end and another failed claim refilled a deleted slot, the next one can fence the trim segment with a copied offset. The fence holds no records and its offset is never read, so the log is unchanged.

Safety does not depend on timing. The grace period only gives slow readers time to finish trimmed segments.

## Invariants

1. Offsets are unique, increasing and without gaps.
2. An acknowledged append stays in the log at its offset until it is trimmed.
3. A fenced writer never commits or trims.
4. Every reader sees a prefix of the same log.
