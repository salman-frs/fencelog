# Contributing

## Setup

Install [rustup](https://rustup.rs), [just](https://github.com/casey/just), [cargo-nextest](https://nexte.st) and [cargo-deny](https://github.com/EmbarkStudios/cargo-deny). The Rust version is pinned in [rust-toolchain.toml](rust-toolchain.toml).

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
| `just conformance` | The driver tests against an S3-compatible endpoint as well as in memory |

`just check` must pass before every commit. Changes to the format or protocol also update [spec/format.md](spec/format.md) and pass `just sim`.

## Conformance

`just conformance` uses `http://127.0.0.1:8333` and the bucket `fencelog` by default. Pass others with `just conformance <endpoint> <bucket>`. Credentials come from the `AWS_*` environment variables.

To run a local [SeaweedFS](https://github.com/seaweedfs/seaweedfs):

```sh
brew install seaweedfs
weed mini -dir=/tmp/seaweedfs -ip=127.0.0.1 -ip.bind=127.0.0.1 -bucket=fencelog
```
