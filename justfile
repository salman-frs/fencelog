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

# Runs the driver tests against an S3-compatible store too, such as `weed mini -bucket=fencelog`.
conformance endpoint="http://127.0.0.1:8333" bucket="fencelog":
    FENCELOG_S3_ENDPOINT={{endpoint}} FENCELOG_S3_BUCKET={{bucket}} \
    AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-local}" AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-local}" \
    AWS_REGION="${AWS_REGION:-us-east-1}" cargo nextest run --locked -p fencelog
