default: check

check: fmt-check lint test deny

fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all --check

lint:
    cargo clippy --workspace --all-targets --locked -- -D warnings

test:
    cargo nextest run --workspace --locked --no-tests=pass
    cargo test --workspace --doc --locked

deny:
    cargo deny --locked check

# Runs many simulation seeds. Replay one with `just sim 1 <seed>`.
sim seeds="100000" first="0":
    FENCELOG_SIM_SEEDS={{seeds}} FENCELOG_SIM_FIRST_SEED={{first}} cargo test --release --locked -p fencelog-sim --test simulation -- --nocapture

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
