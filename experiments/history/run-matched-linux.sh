#!/usr/bin/env bash
set -Eeuo pipefail
cd "$(dirname "$0")/../.."
root="$PWD/target/phase-3r-gh"
artifacts="$root/evidence"
mkdir -p "$artifacts"
mode=${PARITY_HISTORY_MODE:-smoke}
case "$mode" in
    smoke) default_rows=100000; default_candles=14000; max_rows=250000; max_candles=42000; minutes=12; base_gib=8 ;;
    standard) default_rows=1000000; default_candles=155000; max_rows=2000000; max_candles=200000; minutes=30; base_gib=10 ;;
    extended) default_rows=10000000; default_candles=200000; max_rows=10000000; max_candles=200000; minutes=40; base_gib=12 ;;
    recovery) default_rows=1000000; default_candles=155000; max_rows=2000000; max_candles=200000; minutes=30; base_gib=10 ;;
    query) default_rows=10000; default_candles=155000; max_rows=250000; max_candles=200000; minutes=15; base_gib=8 ;;
    *) printf 'Unknown workload mode\n' >&2; exit 2 ;;
esac
bounded_number() {
    local value=$1 default=$2 lower=$3 upper=$4
    [[ "$value" =~ ^(0|[1-9][0-9]{0,7})$ ]] || return 2
    if [[ "$value" == 0 ]]; then value=$default; fi
    ((value >= lower && value <= upper)) || return 2
    printf '%s\n' "$value"
}
rows=$(bounded_number "${PARITY_HISTORY_OBSERVATIONS:-0}" "$default_rows" 10000 "$max_rows")
min_candles=2800
if [[ "$mode" == recovery ]]; then min_candles=14000; fi
if [[ "$mode" == query ]]; then min_candles=50000; fi
candles=$(bounded_number "${PARITY_HISTORY_CANDLES:-0}" "$default_candles" "$min_candles" "$max_candles")
if [[ "$mode" == extended ]] && ((rows <= 2000000)); then base_gib=10; fi
[[ "$(uname -s):$(uname -m)" == Linux:x86_64 ]]
command -v docker >/dev/null
docker_root=$(docker info --format '{{.DockerRootDir}}')
available=$(df -PB1 "$docker_root" | awk 'NR==2 { print $4 }')
floor=$(( (base_gib + (rows + 999999)/1000000) * 1024**3 ))
{
    cat /etc/os-release
    uname -srm
    lscpu
    free -b
    df -T "$docker_root"
    docker version
    docker compose version
    docker info --format 'storage_driver={{.Driver}} docker_root={{.DockerRootDir}}'
    printf 'Mode=%s observations=%s candles=%s disk_floor_bytes=%s\n' "$mode" "$rows" "$candles" "$floor"
} > "$artifacts/environment.txt"
if [[ "${GITHUB_ACTIONS:-false}" == true ]]; then
    # These preinstalled toolchains are outside this Rust, Python and Docker job.
    for optional in /usr/local/lib/android /usr/share/dotnet /usr/local/.ghcup; do
        if [[ -d "$optional" && ! -L "$optional" ]]; then
            du -skx "$optional" >> "$artifacts/optional-tools-disk.txt" 2>/dev/null || true
        fi
    done
fi
if ((available < floor)); then
    printf 'Insufficient free disk: have %s bytes; require %s. Lower the row override before retrying.\n' \
        "$available" "$floor" | tee "$artifacts/preflight.txt" >&2
    exit 1
fi
cp experiments/history/{compose.yaml,compose.ci.yaml,clickhouse.xml} "$artifacts/"
export CARGO_TARGET_DIR="$root/cargo"
rustup toolchain install 1.99.1 --profile minimal > "$artifacts/toolchain.log" 2>&1
rustc +1.99.1 -vV >> "$artifacts/toolchain.log"
manifest=experiments/history/Cargo.toml
cargo +1.99.1 test --locked --manifest-path "$manifest" > "$artifacts/build.log" 2>&1
cargo +1.99.1 build --locked --release --manifest-path "$manifest" >> "$artifacts/build.log" 2>&1
bin="$CARGO_TARGET_DIR/release/parity-history-eval"
timeout 180 "$bin" dataset "$root/dataset" --digest-only --observations "$rows" --candles "$candles" \
    > "$artifacts/dataset.json"

export PARITY_HISTORY_LAB_DISK="$root/unused-bind-path"
export PARITY_HISTORY_LAB_BULK=1
failed=0
for engine in clickhouse timescale quest; do
    scratch=$(mktemp -d "$root/$engine-XXXXXXXX")
    export PARITY_HISTORY_LAB_PASSWORD
    PARITY_HISTORY_LAB_PASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
    if [[ "${GITHUB_ACTIONS:-false}" == true ]]; then
        printf '::add-mask::%s\n' "$PARITY_HISTORY_LAB_PASSWORD"
    fi
    export COMPOSE_PROJECT_NAME="parityhistory$(basename "$scratch" | tr '[:upper:]' '[:lower:]')"
    mkdir -p "$artifacts/$engine"
    compose=(docker compose -f experiments/history/compose.yaml -f experiments/history/compose.ci.yaml --profile "$engine")
    image=$("${compose[@]}" config --images)
    remove_image=0
    if [[ "${GITHUB_ACTIONS:-false}" == true ]] && ! docker image inspect "$image" >/dev/null 2>&1; then
        remove_image=1
    fi
    printf 'Starting %s (%s mode)\n' "$engine" "$mode"
    status=0
    cleanup_failed=0
    timeout --kill-after=45 "$((minutes*60))" bash experiments/history/compare-candidate-linux.sh \
        "$engine" "$mode" "$rows" "$candles" "$bin" "$scratch" \
        > "$scratch/runner.log" 2>&1 || status=$?
    for project in "$COMPOSE_PROJECT_NAME" "$COMPOSE_PROJECT_NAME-restore"; do
        "${compose[@]}" -p "$project" down -v --remove-orphans -t 5 \
            >> "$scratch/runner.log" 2>&1 || cleanup_failed=1
    done
    if ((remove_image && !cleanup_failed)) && docker image inspect "$image" >/dev/null 2>&1; then
        docker image rm "$image" >> "$scratch/runner.log" 2>&1 || cleanup_failed=1
    fi
    if ((cleanup_failed)); then status=1; fi
    python3 experiments/history/summarize-linux.py --collect "$scratch" "$artifacts/$engine"
    printf '{"engine":"%s","exit_code":%s}\n' "$engine" "$status" > "$artifacts/$engine/status.json"
    printf 'Finished %s with exit %s\n' "$engine" "$status"
    unset PARITY_HISTORY_LAB_PASSWORD
    if ((status)); then failed=1; fi
    if ((cleanup_failed)); then break; fi
done
exit "$failed"
