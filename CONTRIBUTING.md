# Contributing

Every task in this repository runs through [just](https://github.com/casey/just). You also need:

- [cargo-nextest](https://nexte.st) and [cargo-deny](https://github.com/EmbarkStudios/cargo-deny)
- Docker with Compose for the emulator tests and the benchmark
- Node.js for the Quint model and the Node.js binding, and Java to check the model with TLC
- [uv](https://docs.astral.sh/uv/) for the Python binding

`rust-toolchain.toml` pins the Rust version.

## Where the code is

[spec/format.md](spec/format.md) describes the protocol, and the code follows it closely. `fencelog-core` implements it as state machines that never touch the network, a clock or a runtime, and its crate documentation lists them. `fencelog` drives those state machines on tokio and `object_store`. `fencelog-sim` drives the same state machines against a simulated store with faults, crashes and pauses.

`bindings/python` and `bindings/node` wrap `fencelog` for Python with PyO3 and for Node.js with napi-rs. They translate types and errors and hold no logic of their own, so their tests only check that translation. Their API documentation lives in `_fencelog.pyi` and in the doc comments that napi-rs turns into `binding.d.ts`.

## Before you open a pull request

Run `just check`. It runs rustfmt, clippy, every test, rustdoc and cargo-deny, the same as CI. The tests include the example in the README.

If you change the public API of `fencelog`, update the bindings too and run `just python` and `just node`. CI runs both.

If you change the storage format or the protocol, update [spec/format.md](spec/format.md) and [spec/protocol.qnt](spec/protocol.qnt) in the same pull request and run `just sim` and `just spec-sim`. CI runs TLC on the model whenever a pull request touches it.

## Commands

| Command | What it does |
|---|---|
| `just check` | Runs rustfmt, clippy, every test, rustdoc and cargo-deny |
| `just sim` | Runs the simulator over many seeds in release mode |
| `just sim 1 <seed>` | Replays one seed, such as one that failed in CI |
| `just python` | Builds the Python binding, checks its type stubs and runs its tests |
| `just node` | Builds the Node.js binding, type-checks and runs its tests |
| `just conformance` | Runs the library and store tests in memory and on the S3 and Azure Blob emulators |
| `just bench` | Runs the benchmark in memory and on both emulators and passes any flags on to `fencelog-bench` |
| `just spec-sim` | Simulates random traces of each model configuration |
| `just spec-check` | Checks every reachable state of each model configuration with TLC |

`just --list` shows the rest, such as `just emulators-down`. The [Long run](.github/workflows/long-run.yml) workflow runs many more simulation seeds and the benchmark when you start it by hand from the Actions tab.

## The protocol model

Each module at the end of [spec/protocol.qnt](spec/protocol.qnt) is a configuration of the model. Late writes and compaction make the state space grow quickly, so each configuration turns on only what it tests. Comments above a configuration explain the choices that aren't obvious.

## Testing another store

The tests run in memory, and also against the store at `FENCELOG_STORE_URL` when you set it. `object_store` reads the credentials from the usual `AWS_*`, `GOOGLE_*` or `AZURE_*` variables:

```sh
FENCELOG_STORE_URL=s3://my-bucket/ci AWS_REGION=eu-west-1 cargo nextest run -p fencelog
```

The tests write under `fencelog-tests/` and leave their objects behind, so point them at a prefix you can delete. [tests/store.rs](crates/fencelog/tests/store.rs) checks the store behavior the protocol depends on, and [tests/log.rs](crates/fencelog/tests/log.rs) tests the log on top of it.

CI doesn't test GCS because it has no usable emulator. [fake-gcs-server](https://github.com/fsouza/fake-gcs-server) lacks the XML upload API that `object_store` uses, and a patched build ignores preconditions.

## Benchmarks

`fencelog-bench` also reads `FENCELOG_STORE_URL`, writes under `fencelog-bench/`, and lists its flags with `--help`. The emulators answer much faster than a cloud store, so their numbers show the library's overhead and the effect of batching. Use `--added-latency-ms` to delay every request like a remote store would.

## Releasing

The version in `bindings/node/package.json` must match the workspace version in `Cargo.toml`, and CI checks that. Publishing a GitHub release runs the [Release bindings](.github/workflows/release-bindings.yml) workflow. It builds wheels and addons for Linux and macOS and publishes them to PyPI, through a trusted publisher on the `pypi` environment, and to npm, through a trusted publisher on each package. If publishing fails, fix the workflow and start it by hand from the Actions tab. It skips files that are already on PyPI.
