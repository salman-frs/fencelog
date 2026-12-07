default: check

check: fmt-check lint test doc deny

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all --check

lint:
    cargo clippy --workspace --all-targets --locked -- -D warnings

test:
    cargo nextest run --workspace --locked --no-tests=pass
    cargo test --workspace --doc --locked

# Fails on broken intra-doc links, which rustdoc only warns about.
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked

deny:
    cargo deny --locked check

# Runs many simulation seeds. Replay one with `just sim 1 <seed>`.
sim seeds="100000" first="0":
    FENCELOG_SIM_SEEDS={{seeds}} FENCELOG_SIM_FIRST_SEED={{first}} cargo test --release --locked -p fencelog-sim --test simulation -- --nocapture

# Builds the Python binding into bindings/python/.venv, then checks its stubs and runs its tests.
python:
    cd bindings/python && uv run maturin develop --uv
    cd bindings/python && uv run python -m mypy.stubtest fencelog
    cd bindings/python && uv run mypy --strict python tests
    cd bindings/python && uv run python -m unittest discover -s tests

# Builds the Node.js binding, then type-checks and runs its tests.
node:
    cd bindings/node && npm ci && npm run build:debug && npm test

quint_version := "0.35.0"
quint := "npx --yes @informalsystems/quint@" + quint_version
spec_configs := "writers readers claims compaction compactedReads seeks compactedSeeks pipelinedReads pipelinedCompaction"
# Simulated only, since it has far more appends than the configurations TLC checks.
spec_sim_configs := spec_configs + " wideWindow"

# Simulates random traces of each configuration in spec/protocol.qnt.
spec-sim samples="1000" configs=spec_sim_configs:
    #!/usr/bin/env bash
    set -euo pipefail
    for config in {{configs}}; do
        echo "$config"
        {{quint}} run --verbosity=1 --main="$config" --max-steps=60 --max-samples={{samples}} spec/protocol.qnt
    done

# Checks every reachable state of each configuration with TLC, which takes hours. Needs Java 21 or later.
spec-check configs=spec_configs:
    #!/usr/bin/env bash
    set -euo pipefail
    for config in {{configs}}; do
        # Quint exits with 0 without checking anything if it fails to hand the model to TLC.
        {{quint}} verify --backend=tlc --main="$config" spec/protocol.qnt | tee /dev/stderr | grep '\[ok\] No violation found' > /dev/null
    done

s3_emulator := "FENCELOG_STORE_URL=s3://fencelog AWS_ENDPOINT=http://127.0.0.1:8333 AWS_ALLOW_HTTP=true AWS_ACCESS_KEY_ID=local AWS_SECRET_ACCESS_KEY=local AWS_REGION=us-east-1"
azure_emulator := "FENCELOG_STORE_URL=az://fencelog AZURE_STORAGE_USE_EMULATOR=true"

# Starts SeaweedFS for S3 and Azurite for Azure Blob in Docker.
emulators: emulator-s3 emulator-azure

emulator-s3:
    docker compose -f conformance/compose.yaml up -d --wait s3

emulator-azure:
    docker compose -f conformance/compose.yaml up -d --wait azure
    conformance/azurite-container.sh fencelog

emulators-down:
    docker compose -f conformance/compose.yaml down

# Runs the driver and store tests in memory and on each emulator.
conformance: conformance-s3 conformance-azure

conformance-s3: emulator-s3
    env {{s3_emulator}} cargo nextest run --locked -p fencelog

conformance-azure: emulator-azure
    env {{azure_emulator}} cargo nextest run --locked -p fencelog

# Benchmarks appends in memory and on each emulator. Flags are passed to fencelog-bench.
[positional-arguments]
bench *flags: emulators
    cargo build --release --locked -p fencelog-bench
    target/release/fencelog-bench "$@"
    env {{s3_emulator}} target/release/fencelog-bench "$@"
    env {{azure_emulator}} target/release/fencelog-bench "$@"
