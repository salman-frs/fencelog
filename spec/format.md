# Format and protocol

This document specifies format version 3: the objects a log keeps in the store, and the steps that writers, readers and sweeps take on them. [`fencelog-core`](../crates/fencelog-core) is the reference implementation, and [protocol.qnt](protocol.qnt) models it.

## Overview

A log keeps its records in segments, which are numbered objects. Each commit creates one segment, and a segment's number is its slot. A manifest object records the writer that owns the log and which parts of the log are still live.

Every segment is created with `If-None-Match: *`, so when several writes race for a slot, exactly one of them creates the segment. Ownership of the log rests on this. Suppose each writer keeps one commit in flight, and writer A has committed segments 1 to 3 in epoch 1 and then stalls. Writer B claims the log: it raises the manifest's epoch to 2, finds slot 4 empty and creates a fence there, which is a segment with no records. When A resumes and tries to create segment 4, the store answers `412 Precondition Failed`. A reads segment 4, finds a fence from a newer epoch and stops writing. B commits its records from slot 5 on, and readers read slots 1 to 5 in order and skip the fence.

The rest of this document deals with what makes the protocol harder than that example. A writer keeps several commits in flight, requests time out and take effect later, compaction copies old segments into larger chunks, and trims delete objects that late writes can then create again. Safety never depends on time.

## Objects

A log lives under a root path:

```
{root}/manifest
{root}/segments/00000000000000000001
{root}/segments/00000000000000000002
{root}/chunks/00000000000000000001
```

Segments hold records as they are committed, and chunks hold the records of runs of segments that compaction replaced. Segment and chunk numbers start at 1 and are written as 20 zero-padded decimal digits.

Writers and readers send four kinds of request: GET, with or without a byte range, PUT with `If-None-Match: *` to create an object, PUT with `If-Match` to replace one, and DELETE. They never list objects. Only a [sweep](#sweeping-orphans) lists.

Integers are little-endian, and checksums are CRC-32C.

### Manifest

The first claim creates the manifest with `If-None-Match: *`. From then on, claims, trims, compaction and deletions replace it with `If-Match` on the version they read.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLMF` |
| 2 | format_version | `3` |
| 16 | log_id | Random, fixed when the log is created |
| 8 | epoch | Starts at 1, incremented by every claim |
| 16 | writer_id | Writer of the latest claim |
| 8 | trim_before | First live offset |
| 8 | compacted_before | Live records below it are in chunks |
| 8 | segment_floor | Readers never read segments below it, since their records are trimmed or compacted |
| 8 | segments_collected_before | Every data segment below it was deleted, and only [orphans](#sweeping-orphans) can be there again |
| 8 | chunk_floor | First live chunk. Every chunk below it ends at or before `trim_before` |
| 8 | next_chunk | Chunk that compaction writes next |
| 8 | chunks_collected_before | Every chunk below it was deleted, and only orphans can be there again |
| 4 | pipeline_depth | At least the pipeline depth of every writer that may still have segment writes in flight |
| 4 | crc | Over all bytes before it |

The bounds are ordered: `1 <= segments_collected_before <= segment_floor` and `1 <= chunks_collected_before <= chunk_floor <= next_chunk`. There are live chunks, meaning `chunk_floor < next_chunk`, exactly when `compacted_before > trim_before`. The live records below `compacted_before` are in the chunks from `chunk_floor` up to `next_chunk`, and the rest are in the segments from `segment_floor` on.

### Segment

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
| 4 | depends_on | Number of slots right before it whose writes were in flight when it was written. `0` for a fence |
| 4 | crc | Over the 70 header bytes before it |

Exactly `record_count` records follow the header, each encoded as `[len: u32][crc: u32][len bytes]`, and nothing follows the last one. A segment with no records is a fence, and any other segment is a data segment.

A segment is at most 64 MiB (67,108,864 bytes) including its header, so a record holds at most 67,108,782 bytes. Readers reject longer segments. The limit keeps every segment far below the single-PUT limit of each supported store, and it bounds the memory a reader needs.

### Chunk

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

The records of the replaced segments that count follow the header in order, encoded as in segments. A chunk is at most 64 MiB including its header, the same as a segment. Its header is shorter than a segment header, so the records of any one segment fit in a chunk.

The live chunks replace consecutive runs of segments, and the last live chunk ends at `segment_floor`. Each live chunk with records starts at the offset where the previous one ends, and the last one ends at `compacted_before`.

## Which segments count

A writer keeps up to its pipeline depth of segment writes in flight, and each one records in `depends_on` how many of the writer's writes were still in flight before it. A data segment counts, meaning its records are part of the log, if each of the `depends_on` slots right before it holds a data segment of the same writer. A slot below `segment_floor` passes this check for any writer. A fence never counts.

A data segment that doesn't count is stale. Either one of the writes it depended on lost its slot to a fence, and its writer commits the same records again in later segments, or its writer was fenced. A stale segment always starts past the end of the counting segments before it, because its offsets include the records of the write that lost its slot. A search by offset therefore never passes the segment that holds the offset, though it may stop early at a stale segment.

Offsets have no gaps. Each data segment that counts starts where the previous data segment that counts ends. A fence's `first_offset` may be out of date, so the protocol never takes an offset from a fence.

Whether a segment counts depends on the segments before it, so readers decide it in slot order. A reader that starts at a slot other than the floor first reads the headers of the slots that the segment there depends on.

Apart from slot 1, the segment floor is always the slot of a segment that counts, or the slot right after one. A stale segment never directly follows a segment that counts, so letting the slots below the floor count never makes a stale segment count.

## Claim

A claim makes a process the only writer of the log.

1. Read the manifest and write it back with `epoch + 1`, the new `writer_id`, and as `pipeline_depth` the larger of the stored value and the claim's own.
2. Find the first empty slot. Probe segment headers from `segment_floor` with a step that doubles until a segment is missing, then bisect. This finds an empty slot right after a segment, or at the floor. An earlier empty slot can only be among the slots that this segment depends on, because its writer saw every slot before those filled. The claim reads their headers too.
3. Find the end of the log. It is the end of the last segment that counts before the empty slot. If no segment at or after `segment_floor` counts, the end is the larger of `trim_before` and `compacted_before`.
4. Create a fence in the empty slot. If the slot is taken, look for the first empty slot again:
   - A segment from a newer epoch in the slot means a newer claim has won, and this claim fails as fenced.
   - An earlier writer that keeps committing can keep taking the slot. After a configured number of taken slots, the claim fails as contended.
   - An empty slot means that the fence write failed without effect, and the claim sends it again, as described under [commit](#commit).
5. Create fences in the slots that follow, until the number of fences, the first one included, reaches the `pipeline_depth` that step 1 read. Earlier writers may still write these slots, and nothing they write there counts, because it depends on the slot of the first fence. A slot that holds a segment from a newer epoch fails the claim as fenced.
6. Read the manifest again. The claim succeeds only if its epoch is still the one from step 1.

The new writer starts in the slot after the last fence. No earlier writer can write a slot after the fences, so a stale segment of an earlier writer never follows a segment of the new writer.

## Commit

A writer keeps up to its pipeline depth of segment writes in flight, each to the next slot, with `depends_on` set to the number of its writes still in flight before it. A batch is written once it fills the configured segment size, or once a configured time has passed both since its first record and since the previous commit. It takes as many of the oldest waiting records as fit, and at least one. A segment is acknowledged once it and every segment before it are stored.

When a segment write gets `412`, the writer reads the header in that slot:

- If it is the header the writer wrote, an earlier attempt succeeded.
- If it is a fence from a lower epoch, a claim that lost to this writer's claim placed it. The write has lost its slot, and every later write in flight is void, because those segments depend on that slot. Once all writes in flight have finished, the writer writes the batches of the lost and void writes again, in order, starting with a `depends_on` of zero.
- If the slot is empty, the write failed without effect, as described below.
- Anything else means the writer is fenced.

On a timeout or a `5xx`, the writer sends the same bytes again. Every request has a timeout, and a request that timed out may still take effect later. The checks above cover that case.

A conditional create can also fail while the object is missing. S3 answers `409 ConditionalRequestConflict` while a conflicting request on the same key is in flight, such as the writer's own earlier attempt that timed out, and clients report that like a `412`. A create that conflicted and then finds its object missing neither took effect nor lost, so it is sent again with the same bytes, as after a timeout and within the retry limit. This holds for segments, fences, chunks and the claim's first manifest. Sending the same bytes again never adds anything a late copy of the first attempt couldn't, so the checks above still decide the outcome.

When a manifest write gets `412`, the writer reads the manifest and compares it with the bytes it wrote. If they differ but the stored manifest still has the writer's epoch, an earlier write by the same writer took effect late. Within an epoch only its writer changes the manifest, so the writer adopts the stored manifest and continues. Every manifest write of a writer sets `pipeline_depth` to the writer's own depth, since its claim fenced every slot that earlier writers could still write.

## Trim and deletion

A trim to an offset at or below `compacted_before` searches the live chunks and sets `chunk_floor` to the first chunk that ends after the offset.

A trim to a larger offset finds the segment that counts and holds the record before the offset, by searching from `segment_floor` and then reading headers forward as readers do. It sets `segment_floor` to that segment, or to the next slot if the segment ends at the offset. No chunk stays live, so `chunk_floor` becomes `next_chunk`. If `segment_floor` moved, the trim also increments `next_chunk`, for the reason given under [compaction](#compaction).

Either kind of trim sets `trim_before` to the offset.

After a grace period, the writer deletes every segment in `[segments_collected_before, segment_floor)` except fences, and every chunk in `[chunks_collected_before, chunk_floor)`. Then it advances both bounds.

A trim, compaction or deletion that keeps failing doesn't stop the writer, and commits continue. A failed trim is reported to its caller, and the writer tries compaction and deletion again after a pause.

## Compaction

Compaction replaces a run of segments that starts at `segment_floor` with chunk `next_chunk`. It starts once the writer has acknowledged a segment at least the configured number of slots after `segment_floor`.

1. Read the segments in order from `segment_floor`. Skip fences and stale segments, and check that each segment that counts continues the previous one. Stop right after the first segment that counts at or past the configured number of slots. Also stop right before a segment that counts and would make the chunk longer than the configured size, unless the chunk has no records yet.
2. Create the chunk with `first_segment` set to `segment_floor` and `end_segment` set to the first segment it doesn't hold.
   - On `412`, read the header of the stored chunk. If it starts at `segment_floor`, an earlier attempt by this writer or an earlier one built it from the same segments, and the writer uses that chunk in place of its own.
   - Any other header means the log is corrupt.
   - A missing chunk means that the write failed without effect, and compaction starts over after a pause.
3. Write the manifest with `next_chunk + 1`, with `segment_floor` set to the chunk's `end_segment`, and with `compacted_before` set to the chunk's end offset if the chunk holds records. If no chunk was live and this one holds no records, `chunk_floor` moves past it too.
4. Delete the replaced segments the same way as trimmed ones.

Only a newer writer changes the segments between `segment_floor` and the last segment a writer has acknowledged. A missing segment or a gap in step 1 therefore means the writer is fenced.

`segment_floor` only changes together with `next_chunk`. Every manifest with the same `next_chunk` therefore has the same `segment_floor`, and a chunk found at `next_chunk` starts at that floor and holds the records of the segments after it, whoever built it. A trim that moves `segment_floor` increments `next_chunk` to keep this true. An attempt to write the previous chunk, built from the old floor, may still land, and it then lands below `chunk_floor`, where readers never look.

## Reading

1. Read the manifest and reject offsets below `trim_before`.
2. Below `compacted_before`, search the live chunks for the chunk to start from and read chunks in order. After the last chunk that the manifest lists, read the manifest again, since compaction may have added chunks in the meantime.
3. From `compacted_before` on, search from `segment_floor` for the segment to start from. The search steps over fences.
4. Read segments in order and skip fences and stale segments, as described in [which segments count](#which-segments-count).
5. At a missing segment, poll with backoff and read the manifest again from time to time.

A search for an offset reads one header per probe. It may probe in any order, and the order only changes how many requests it takes. It ends once it has read the header of the object that holds the offset, or the headers of the objects directly before and after where reading starts. Readers and trims guess which object holds the offset by assuming that records are spread evenly between the offsets they know: `trim_before`, `compacted_before` and those in the headers read so far. When a guess fails to halve the objects left, one gallop or bisection probe follows it. A guided search therefore takes at most about twice the probes of a search that only gallops and bisects.

The reader fails with `Trimmed` when the manifest shows that a trim has passed its position. It checks the manifest when a data segment starts after its position or doesn't continue the previous data segment, and when a chunk is missing or doesn't continue the previous chunk. Only a trim can make a chunk missing or discontinuous. A search that started from an older manifest may probe a chunk that a trim has since deleted, and the reader then searches again from the current manifest.

A reader that reads segments more than the grace period behind compaction may find them deleted. It waits at the missing segment until it reads the manifest again, and then continues from the chunks. It may also find a failed claim's fence where a deleted segment was, step over it and reach a data segment that starts after its position. The manifest then shows its position below `compacted_before`, and it continues from the chunks in that case too.

## Safety of deletion

Deleting a segment makes its slot writable again, and a paused writer may write it later. Two rules keep such late writes out of the log.

First, a writer only writes slots after its last acknowledged commit and within its pipeline depth of it. The claim that replaced the writer fenced every one of those slots that was still empty. Fences are never deleted, so a late write gets `412` and the writer learns it is fenced.

Second, a claim can pause between its manifest write and its first fence while a newer writer trims and deletes. Its search for the first empty slot may then take a deleted slot for an empty one and fence it. Step 6 of the claim catches this, because the epoch has moved on.

A deleted slot can therefore only be written again by a failed claim's fence or by a delayed retry of the segment's original bytes. The writer never deletes a slot it still writes, since the segment floor never passes its first write in flight. Such a copy stays below `segment_floor`, where only readers that were already past the floor look, until a [sweep](#sweeping-orphans) deletes it. A fence holds no records, so such a reader only sees a gap after it and checks the manifest.

Compacted segments are deleted the same way as trimmed ones, so all of this holds for them as well. A deleted chunk can be created again by a delayed retry or by a writer that was fenced while compacting. Its number is below `chunk_floor`, where readers never look, until a sweep deletes it.

A failed claim's fence can still enter the live log. If the log was trimmed to its end and another failed claim refilled a deleted slot, the next failed claim can fence the trim segment with a copied offset. That fence holds no records and its offset is never read, so the log stays the same.

The grace period gives slow readers time to finish reading trimmed segments, and safety doesn't depend on it.

## Sweeping orphans

An orphan is a data segment below `segments_collected_before` or a chunk below `chunks_collected_before`. A late write created it again after the writer had deleted it, as described under [safety of deletion](#safety-of-deletion). An orphan isn't part of the log, and it takes up storage until a sweep deletes it.

1. Read the manifest.
2. List the segments. Each one below `segments_collected_before` that is longer than a segment header is an orphan. A fence is exactly as long as a header, and a data segment is longer.
3. List the chunks. Each one below `chunks_collected_before` is an orphan.
4. Delete the orphans.

A sweep needs no claim, so any process may run one at any time, alongside writers, readers and other sweeps. The collected bounds only grow, so the orphans a sweep finds stay below the bounds of every later manifest. Below those bounds, a slot is empty, holds a fence that was never deleted, or holds what a deleted slot can receive: the segment's original bytes or a failed claim's fence. A fence that was never deleted stands in a slot that never held a data segment, so a sweep never lists a data segment there and keeps the fence. The sweep doesn't read a slot again before deleting it. Its delete may therefore remove a failed claim's fence that took the slot after another delete. Deleting the original bytes or such a fence leaves the slot as its first deletion left it, so the argument above still holds.

Fences are never deleted, so every sweep lists all of them.

## Invariants

1. Offsets are unique, increasing and without gaps.
2. An acknowledged append stays in the log at its offset until it is trimmed.
3. A fenced writer never commits or trims.
4. Every reader sees a prefix of the same log.
