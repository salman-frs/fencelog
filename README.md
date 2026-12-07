# Fencelog

Fencelog is an append-only log that lives in your object storage bucket. One writer appends at a time and any number of readers follow it. You don't run a broker, a lock service or a database next to it, because the bucket's conditional writes do all the coordination.

The library is meant as a building block. It stores records and gives them offsets, and what a record means is up to you. Write-ahead logs, event logs and replicated state machines need a log like this underneath, and Fencelog gives you one with the hard part done: once a writer has been replaced, it can never commit again, no matter how long it was paused or how late its requests arrive.

Fencelog is young. The API and the storage format still change between 0.x releases.

## How it works

S3 has supported conditional writes since 2024, and Google Cloud Storage and Azure Blob Storage had them before that. When several clients race to create the same object with `If-None-Match: *`, exactly one of them succeeds. Fencing rests on that rule, and updates to the log's manifest use `If-Match` the same way.

The writer commits each batch of records as a new segment object in the next numbered slot. To take over, a new writer raises the epoch in the manifest and then fills the slots the old writer could still reach with empty segments called fences. The old writer's next commit lands on a fence and fails, and from then on it knows it has been replaced. Readers read the slots in order and skip the fences.

## Usage

```sh
cargo add fencelog
```

```rust
use std::sync::Arc;

use fencelog::{Log, Options};
use futures::StreamExt;
use object_store::memory::InMemory;

#[tokio::main]
async fn main() -> fencelog::Result<()> {
    let log = Log::new(Arc::new(InMemory::new()), "orders", Options::default());

    let writer = log.writer().await?; // takes over the log from any previous writer
    let offset = writer.append("first order").await?; // returns once the record is stored

    let mut records = log.read_from(offset); // keeps waiting for new records at the end
    let record = records.next().await.unwrap()?;
    assert_eq!(record.data, "first order");
    Ok(())
}
```

To use a real bucket, swap `InMemory` for `AmazonS3`, `GoogleCloudStorage` or `MicrosoftAzure` from the [`object_store`](https://docs.rs/object_store) crate, with its `aws`, `gcp` or `azure` feature enabled. The [crate documentation](https://docs.rs/fencelog) covers error handling, rebuilding state after a restart, trimming and store permissions.

### Python and Node.js

The same library is available for [Python](bindings/python) with asyncio and for [Node.js](bindings/node) with TypeScript types. They run the Rust code, so they give the same guarantees, and logs written from one language can be read from another.

```sh
pip install fencelog
npm install fencelog
```

```python
store = fencelog.Store("s3://my-bucket/logs")
log = fencelog.Log(store, "orders")
writer = await log.writer()
offset = await writer.append(b"first order")
```

## Guarantees

1. Once `append` returns an offset, the record stays at that offset until you trim the log.
2. Offsets start at 0 and go up by one, with no gaps and no duplicates.
3. A writer that a newer writer has replaced can't commit or trim again.
4. Every reader sees a prefix of the same sequence of records.

No clock decides who may write. A process can pause for any length of time, and a timed-out write can land at any later point, without breaking these guarantees.

The protocol has a written [specification](spec/format.md) and a [Quint model](spec/protocol.qnt). TLC explores every reachable state of small configurations of the model and checks the four guarantees in each. The protocol code in `fencelog-core` runs in a deterministic simulator that drops and delays requests, lands timed-out writes late, takes the store offline, and crashes and pauses processes. CI runs the simulator on every pull request.

## Costs and limits

Every commit is one PUT, and appends that arrive while a commit is in flight share the next one. Before a commit, the writer waits up to `WriterConfig::linger` for more appends to fill the batch, so an append takes about one PUT plus the linger. Setting `WriterConfig::pipeline_depth` above 1 runs several commits at once. Throughput rises under load, but the log gets more, smaller segments and seeks read more headers.

Reading a log from the start takes about one GET per chunk, because the writer merges segments into chunks in the background. A reader that starts at an arbitrary offset reads a few headers to find it. A reader that has caught up polls for new records with backoff, at most `ReaderConfig::max_poll_delay` apart. To see what all this costs on your store, run [`fencelog-bench`](crates/fencelog-bench) against it.

Each log has a single writer, so its append rate is capped by what one process can commit. To go beyond that, split your data across several logs. Fencelog has no keys, indexes or consumer groups. Readers keep track of their own offsets, and the writer decides when to trim. A record can be up to `MAX_RECORD_LEN`, just under 64 MiB, and a reader holds a whole segment in memory.

## Stores

Fencelog works with any [`object_store`](https://docs.rs/object_store) backend that supports conditional writes (`If-None-Match` and `If-Match`) and has strong read-after-write consistency. S3, Google Cloud Storage and Azure Blob Storage provide both. CI runs the conformance suite against SeaweedFS for the S3 API and Azurite for the Azure Blob API. GCS has no usable emulator and isn't tested in CI, but you can [run the suite against your own bucket](CONTRIBUTING.md#testing-another-store).

Writers and readers find the end of the log by reading objects that don't exist yet, so they must be able to tell a missing object from a forbidden one. On S3, give them `s3:ListBucket` on the bucket as well as `s3:GetObject`, and `s3:PutObject` and `s3:DeleteObject` for writers. Without `s3:ListBucket`, S3 answers `403 Access Denied` instead of `404 Not Found` for a missing object, and every writer and reader fails.

A write that times out can still land after the writer has deleted the object it was writing. The orphan it leaves behind is never read and only costs storage. Run `log.sweep()` from any process, for example once a day, to delete orphans. A sweep lists the log's objects, reads the manifest and deletes orphans.

## Crates

| Crate | Contents |
|---|---|
| [fencelog](crates/fencelog) | The library, built on tokio and `object_store` |
| [fencelog-core](crates/fencelog-core) | The protocol as state machines that do no IO |
| [fencelog-sim](crates/fencelog-sim) | The deterministic simulator |
| [fencelog-bench](crates/fencelog-bench) | A benchmark for appends and reads against any store |
| [bindings/python](bindings/python) | The `fencelog` package for Python |
| [bindings/node](bindings/node) | The `fencelog` package for Node.js |

## License

[Apache-2.0](LICENSE)
