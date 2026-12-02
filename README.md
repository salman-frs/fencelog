# Fencelog

Fencelog is a Rust library for durable, append-only logs on object storage such as S3. Use it as a write-ahead log, event log or queue without running Kafka, a database or a cluster. The bucket holds all state, a new writer fences the old one, and any number of readers follow the tail. The writer compacts small segments into chunks in the background, so reading a long log from the start takes one request per chunk instead of one per commit.

Status: early development. The API and the storage format may still change.

## Usage

```rust
use std::sync::Arc;

use fencelog::{Log, Options};
use futures::StreamExt;
use object_store::memory::InMemory;

let log = Log::new(Arc::new(InMemory::new()), "orders", Options::default());

let writer = log.writer().await?; // claims the log and fences the previous writer
let offset = writer.append("first order").await?; // returns once the record is durable

let mut records = log.read_from(offset); // follows the tail
let record = records.next().await.unwrap()?;
```

A writer commits one segment at a time by default. Set `WriterConfig::pipeline_depth` to keep several segment writes in flight, which raises throughput and cuts latency when batches fill up, at the cost of more segments under steady load and about one more GET per seek.

A write that times out may still land after the writer deleted its segment or chunk. Such orphans are not part of the log, but they take up storage. `log.sweep()` lists the log's objects and deletes the orphans. It needs permission to list objects, which writers and readers do not, and it can run in any process alongside them, for example once a day.

The store can be any [`object_store`](https://docs.rs/object_store) implementation that supports conditional writes (`If-None-Match` and `If-Match`) and strong read-after-write consistency. CI runs the [conformance suite](CONTRIBUTING.md#conformance) on SeaweedFS (S3 API) and Azurite (Azure Blob API).

## Crates

| Crate | Contents |
|---|---|
| [fencelog](crates/fencelog) | The library: a driver on tokio and `object_store` |
| [fencelog-core](crates/fencelog-core) | Protocol state machines without IO |
| [fencelog-sim](crates/fencelog-sim) | Deterministic simulation with faults, crashes and pauses |
| [fencelog-bench](crates/fencelog-bench) | Append benchmark against any store |

## Documentation

- [Format and protocol](spec/format.md)
- [Protocol model](spec/protocol.qnt)
- [Contributing](CONTRIBUTING.md)

## License

[Apache-2.0](LICENSE)
