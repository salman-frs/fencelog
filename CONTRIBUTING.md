# Contributing

## Setup

Install [rustup](https://rustup.rs), [just](https://github.com/casey/just), [cargo-nextest](https://nexte.st) and [cargo-deny](https://github.com/EmbarkStudios/cargo-deny). The Rust version is pinned in [rust-toolchain.toml](rust-toolchain.toml). Conformance tests and benchmarks also need Docker with Compose. The protocol model needs [Node.js](https://nodejs.org), and checking it with TLC also needs Java 21 or later.

On macOS:

```sh
brew install just cargo-nextest cargo-deny
```

## Commands

| Command | Runs |
|---|---|
| `just check` | Formatting, clippy, all tests and cargo-deny |
| `just sim` | 100,000 simulation seeds in release mode |
| `just sim 1 <seed>` | One seed, to replay a failure |
| `just conformance` | Driver and store tests in memory and on the S3 and Azure Blob emulators |
| `just conformance-s3`, `just conformance-azure` | The same on one emulator |
| `just bench` | Append benchmark in memory and on each emulator |
| `just spec-sim` | 1,000 random traces of each configuration of the protocol model |
| `just spec-check` | Every reachable state of each configuration with TLC, which takes hours |
| `just spec-check writers` | The same for one configuration |

`just check` must pass before every commit. Changes to the format or protocol also update [spec/format.md](spec/format.md) and [spec/protocol.qnt](spec/protocol.qnt), and pass `just sim` and `just spec-sim`.

[CI](.github/workflows/ci.yml) runs `just check`, both conformance suites and 10,000 seeds on every pull request and every push to `main`. Each night it also runs a million new seeds and the benchmark, and adds the benchmark tables to the run summary. [Spec](.github/workflows/spec.yml) runs `just spec-check` on each configuration for pull requests that change the model or the justfile. It skips a configuration that already passed with the same model and Quint version.

## Protocol model

[spec/protocol.qnt](spec/protocol.qnt) models the claim, writer and reader state machines of `fencelog-core` in [Quint](https://quint-lang.org). The store applies each request atomically, writes may time out and land later, and any process may pause or stop for good. Compaction may replace any run of segments that starts at the segment floor and ends at or right after a segment that counts, which covers every chunk size. A sweep lists each orphan at any point and deletes it at any later point. The model checks the invariants from [spec/format.md](spec/format.md#invariants), and its `observation` definitions show that the hard cases are reachable. Late writes and compaction multiply the state space, so each configuration enables only what it needs.

| Configuration | Appends of each writer session | Pipeline depths | Readers | Writes that time out | Compaction | Sweeps | Probes |
|---|---|---|---|---|---|---|---|
| `writers` | 1, 1 | 1, 1 | 0 | All | No | Yes | Gallop and bisect |
| `readers` | 2, 1 | 1, 1 | 1 | None | No | No | Gallop and bisect |
| `claims` | 1, 0, 0, 0 | 1, 1, 1, 1 | 0 | None | No | No | Gallop and bisect |
| `compaction` | 2 | 1 | 0 | Manifest and chunk writes | Yes | Yes | Gallop and bisect |
| `compactedReads` | 2 | 1 | 1 | None | Yes | No | Gallop and bisect |
| `seeks` | 1, 1 | 1, 1 | 1 | None | No | No | Any order |
| `compactedSeeks` | 2 | 1 | 1 | None | Yes | No | Any order |
| `pipelinedReads` | 2, 1 | 2, 1 | 1 | None | No | No | Gallop and bisect |
| `pipelinedCompaction` | 2, 0 | 2, 1 | 0 | None | Yes | No | Gallop and bisect |
| `wideWindow` | 3, 2 | 3, 1 | 0 | None | No | No | Gallop and bisect |

In `wideWindow`, a claim that fenced only its first slot would let a stale segment follow the new writer's segments, which `just spec-sim` finds. `just spec-check` leaves it out, since it has far more appends than the other configurations.

A late segment write lands only in an empty slot, as the write of a paused writer would, unless its slot was collected, which `writers` covers. Sweeps only have orphans to delete where segment or chunk writes land late, so only `writers` and `compaction` run them. So the pipelined configurations leave late writes out. In `pipelinedCompaction`, the second writer appends nothing. Its fence can still take a slot inside the first writer's pipeline, which then writes the void batches again after a stale segment that compaction has to pass.

Reader and trim searches in `seeks` and `compactedSeeks` may probe any slot they have left, which covers every estimate of a guided search. Each probe then branches into one state per slot, so the larger configurations only gallop and bisect.

On the 4-core CI runners, TLC checks `claims` in about 50 minutes and every other configuration in 30 minutes or less.

## Conformance

The recipes start [SeaweedFS](https://github.com/seaweedfs/seaweedfs) (S3 API) and [Azurite](https://github.com/Azure/Azurite) (Azure Blob API) from [conformance/compose.yaml](conformance/compose.yaml). `just emulators-down` stops them.

[tests/store.rs](crates/fencelog/tests/store.rs) checks the store guarantees the protocol needs. [tests/log.rs](crates/fencelog/tests/log.rs) tests the log on top of them.

To test another store, set `FENCELOG_STORE_URL`, for example to `s3://bucket`, `gs://bucket` or `az://container`, and the `AWS_*`, `GOOGLE_*` or `AZURE_*` variables that [`object_store`](https://docs.rs/object_store) reads.

```sh
FENCELOG_STORE_URL=s3://my-bucket/ci AWS_REGION=eu-west-1 cargo nextest run -p fencelog
```

Tests write to `fencelog-tests/` under the URL's path and do not clean up.

GCS has no local emulator. [fake-gcs-server](https://github.com/fsouza/fake-gcs-server) lacks the [XML upload API](https://github.com/fsouza/fake-gcs-server/pull/1164) that `object_store` uses, and a patched build ignores preconditions and fails the store tests.

## Benchmark

[fencelog-bench](crates/fencelog-bench) writes a new log for each concurrency level and keeps that many appends in flight for a fixed time. Then it reads the log from the start, as a process that recovers from it would, and reads one record at each of 100 offsets spread over the log, as consumers that resume from a stored offset would. It prints a Markdown table with throughput, p50, p99 and max latency, store requests per million appends, read throughput, GETs per million records read, and GETs and p50 latency per seek. Compaction requests are counted with the appends. Deletions after the grace period are not measured, and retries inside the store client are not counted. `--chunk-segments 0` turns compaction off.

```sh
just bench --concurrency 1,64,1024 --record-bytes 256 --seconds 30
cargo run --release -p fencelog-bench -- --help
```

To benchmark another store, run the binary with `FENCELOG_STORE_URL` set. It writes to `fencelog-bench/` under the URL's path. The cost of a million appends is the PUT count per million appends times the provider's price per PUT.

Emulator numbers show library overhead and the effect of batching, not cloud latency. `--added-latency-ms` delays every request to model a remote store, for example to compare `--linger-ms` or `--pipeline-depth` values:

```sh
cargo run --release -p fencelog-bench -- --added-latency-ms 30 --linger-ms 0
```
