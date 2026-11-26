#!/usr/bin/env bash
# Disposable loopback-only PostgreSQL for the actual integrated Rust oracle.
set -euo pipefail
umask 077
export PARITY_HISTORY_EVIDENCE_DIR="${PARITY_HISTORY_EVIDENCE_DIR:-target/integrated-linux/evidence}"
export PARITY_HISTORY_LIFECYCLE=1
mkdir -p "$PARITY_HISTORY_EVIDENCE_DIR"
readonly image="${PARITY_LAB_IMAGE:-timescale/timescaledb:2.32.1-pg18@sha256:72838eb4cca0cad96ce524f012661c11a3ccf3749187f9c8d2f13ff37708d629}"
readonly rust_version="${PARITY_RUST_VERSION:-1.99.1}"
readonly free_bytes="$(df -PB1 . | awk 'NR==2 { print $4 }')"
((free_bytes >= 4 * 1024 * 1024 * 1024)) || { echo 'Need 4 GiB free for the smoke job.' >&2; exit 1; }
{
    uname -a
    lscpu
    free -b
    df -h .
    rustup run "$rust_version" rustc --version
    docker version --format '{{.Server.Version}}'
} > "$PARITY_HISTORY_EVIDENCE_DIR/environment.txt"

readonly stem="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
readonly history_db="parity_history_test_$stem"
readonly authority_db="parity_history_test_$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
export POSTGRES_PASSWORD="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
readonly container="parity-integrated-$stem"
docker run -d --name "$container" --memory 2g --cpus 2 --publish 127.0.0.1::5432 \
    --env POSTGRES_PASSWORD --env POSTGRES_INITDB_ARGS=--data-checksums "$image" -c fsync=on -c synchronous_commit=on \
    -c full_page_writes=on -c timescaledb.telemetry_level=off >/dev/null
trap 'docker rm -fv "$container" >/dev/null' EXIT
ready=false
for _ in {1..30}; do
    if docker exec "$container" pg_isready -q -h 127.0.0.1 -U postgres; then
        ready=true
        break
    fi
    sleep 1
done
"$ready"
docker exec "$container" createdb -U postgres "$history_db"
docker exec "$container" createdb -U postgres "$authority_db"
readonly port="$(docker port "$container" 5432/tcp | sed -n 's/^127\.0\.0\.1://p')"
[[ "$port" =~ ^[0-9]+$ ]]
export PARITY_HISTORY_SLICE_URL="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1:$port/$history_db?sslmode=disable"
export PARITY_HISTORY_AUTHORITY_URL="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1:$port/$authority_db?sslmode=disable"
docker exec "$container" psql -X -U postgres -d "$history_db" -At -c \
    "SELECT version(),current_setting('fsync'),current_setting('synchronous_commit'),
       current_setting('full_page_writes'),current_setting('data_checksums'),current_setting('timescaledb.license',true)" \
    >> "$PARITY_HISTORY_EVIDENCE_DIR/environment.txt"
if ! rustup run "$rust_version" cargo test --locked --release --test history_core -- \
        --ignored --exact isolated_history_core --nocapture; then
    echo '{"isolated_history_core":"failed"}' > "$PARITY_HISTORY_EVIDENCE_DIR/correctness.json"
    exit 1
fi
echo '{"isolated_history_core":"passed"}' > "$PARITY_HISTORY_EVIDENCE_DIR/correctness.json"
