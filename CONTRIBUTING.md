# Contributing

## Setup

Install [rustup](https://rustup.rs), [just](https://github.com/casey/just), [cargo-nextest](https://nexte.st) and [cargo-deny](https://github.com/EmbarkStudios/cargo-deny). The Rust version is pinned in [rust-toolchain.toml](rust-toolchain.toml). Conformance tests and benchmarks also need Docker with Compose.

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

`just check` must pass before every commit. Changes to the format or protocol also update [spec/format.md](spec/format.md) and pass `just sim`.

[CI](.github/workflows/ci.yml) runs `just check`, both conformance suites and 10,000 seeds on every pull request and every push to `main`. Each night it also runs a million new seeds and the benchmark, and adds the benchmark tables to the run summary.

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

[fencelog-bench](crates/fencelog-bench) writes a new log for each concurrency level and keeps that many appends in flight for a fixed time. It prints a Markdown table with throughput, p50, p99 and max latency, and store requests per million appends. Retries inside the store client are not counted.

```sh
just bench --concurrency 1,64,1024 --record-bytes 256 --seconds 30
cargo run --release -p fencelog-bench -- --help
```

To benchmark another store, run the binary with `FENCELOG_STORE_URL` set. It writes to `fencelog-bench/` under the URL's path. The cost of a million appends is the PUT count per million appends times the provider's price per PUT.

Emulator numbers show library overhead and the effect of batching, not cloud latency.
