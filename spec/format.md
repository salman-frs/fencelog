# Format and protocol

Format version 1. The reference implementation is [`fencelog-core`](../crates/fencelog-core), and [protocol.qnt](protocol.qnt) models it.

## Objects

A log lives under a root path:

```
{root}/manifest
{root}/segments/00000000000000000001
{root}/segments/00000000000000000002
```

Segment numbers start at 1 and are written as 20 zero-padded digits. The protocol uses GET (with byte ranges), PUT with `If-None-Match: *`, PUT with `If-Match`, and DELETE. It never lists objects.

Integers are little-endian. Checksums are CRC-32C.

## Manifest

The first claim creates the manifest with `If-None-Match: *`. Claims, trims and deletions then replace it with `If-Match` on the version they read.

| Bytes | Field | Meaning |
|---|---|---|
| 4 | magic | `FLMF` |
| 2 | format_version | `1` |
| 16 | log_id | Random, fixed when the log is created |
| 8 | epoch | Starts at 1, incremented by every claim |
| 16 | writer_id | Writer of the latest claim |
| 8 | trim_before | First live offset |
| 8 | trim_segment | Every data segment below it ends at or before `trim_before` |
| 8 | collected_before | Every data segment below it is deleted |
| 4 | crc | Over all bytes before it |

`1 <= collected_before <= trim_segment` always holds.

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

## Claim

1. Read the manifest and write it back with `epoch + 1` and the new `writer_id`.
2. Find the tail. Probe segment headers from `trim_segment`, doubling the step until a segment is missing, then bisect. The next offset is the end of the last data segment at or after `trim_segment`, or `trim_before` if there is none.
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

A trim writes `trim_before` and `trim_segment` to the manifest, using the same offset search as readers. After a grace period, the writer deletes every segment in `[collected_before, trim_segment)` except fences, then advances `collected_before`.

A trim or deletion that keeps failing does not stop the writer, and commits continue. The writer abandons the operation and retries after a pause. A failed trim is reported to its caller. Deletion is retried.

## Reading

1. Read the manifest and reject offsets below `trim_before`.
2. Search from `trim_segment` for the start segment. The search bisects over data segments and steps over fences.
3. Read segments in order and skip fences.
4. At a missing segment, poll with backoff and re-read the manifest from time to time.

The reader fails with `Trimmed` when the manifest shows that a trim passed it. It also checks the manifest when a data segment starts after its position or does not continue the previous data segment.

## Safety of deletion

Deleting a segment makes its slot writable again, and a paused writer may write it later. Two rules keep such late writes out of the log:

- A writer always writes the slot after its own last commit. If another writer took that slot, it holds the fence of the claim that replaced the first writer. Fences are never deleted, so the late write gets `412` and the writer learns it is fenced.
- A claim can pause between its manifest write and its fence while a newer writer trims and deletes. Its tail search may then take a deleted slot for free and fence it. Step 4 of the claim catches this, because the epoch has moved on.

A deleted slot can therefore only be written again by a failed claim's fence or by a delayed retry of the segment's original bytes. Such a copy stays below `trim_segment`, where readers never look, and is never deleted, so it remains as an orphan object.

A failed claim's fence can still enter the live log: if the log was trimmed to its end and another failed claim refilled a deleted slot, the next one can fence the trim segment with a copied offset. The fence holds no records and its offset is never read, so the log is unchanged.

Safety does not depend on timing. The grace period only gives slow readers time to finish trimmed segments.

## Invariants

1. Offsets are unique, increasing and without gaps.
2. An acknowledged append stays in the log at its offset until it is trimmed.
3. A fenced writer never commits or trims.
4. Every reader sees a prefix of the same log.
