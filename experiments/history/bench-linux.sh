#!/usr/bin/env bash
# Run only on a dedicated host and bounded disk. Keep raw outputs after every failure.
set -euo pipefail
engine=${1:?usage: bench-linux.sh clickhouse|timescale|quest [observations] [candles] [batch] [rate]}
observations=${2:-1000000}
candles=${3:-155000}
batch=${4:-1000}
rate=${5:-100000}
case "$engine" in clickhouse|timescale|quest) ;; *) exit 2 ;; esac
: "${PARITY_HISTORY_LAB_DISK:?Use a fresh, dedicated, quota-bounded host directory}"
: "${PARITY_HISTORY_LAB_PASSWORD:?Generate a disposable lab credential}"
[[ "$PARITY_HISTORY_LAB_DISK" = /* ]] || { printf '%s\n' 'Use an absolute lab disk path.' >&2; exit 2; }
cd "$(dirname "$0")/../.."
run="target/phase-3r/linux-$engine-$(date -u +%Y%m%dT%H%M%S%N)"
mkdir -p "$run"
if [[ -e "$PARITY_HISTORY_LAB_DISK/$engine" ]]; then
    printf '%s\n' 'Use a fresh disk directory for each run.' >&2
    exit 2
fi
mkdir -p "$PARITY_HISTORY_LAB_DISK/$engine"
compose=(docker compose -f experiments/history/compose.yaml --profile "$engine")
manifest=experiments/history/Cargo.toml
cargo build --locked --release --manifest-path "$manifest"
bin=experiments/history/target/release/parity-history-eval
uname -a > "$run/kernel.txt"
lscpu > "$run/cpu.txt"
df -T "$PARITY_HISTORY_LAB_DISK" > "$run/filesystem.txt"
rustc -vV > "$run/rustc.txt"
"${compose[@]}" config --images > "$run/images.txt"
"${compose[@]}" up -d "$engine" > "$run/start.log" 2>&1
sampler=
writer=
cleanup() {
    if [[ -n "$writer" ]]; then kill "$writer" 2>/dev/null || true; fi
    if [[ -n "$sampler" ]]; then kill "$sampler" 2>/dev/null || true; fi
    "${compose[@]}" logs --no-color "$engine" > "$run/engine.log" 2>&1 || true
    "${compose[@]}" stop "$engine" >> "$run/start.log" 2>&1 || true
}
trap cleanup EXIT
container=$("${compose[@]}" ps -q "$engine")
docker inspect --format '{{.Image}} {{.HostConfig.Memory}} {{.HostConfig.NanoCpus}}' "$container" > "$run/limits.txt"
timeout 1800 docker stats --format '{{json .}}' "$container" > "$run/resources.jsonl" 2> "$run/stats.stderr" &
sampler=$!
ready=false
for attempt in {1..45}; do
    case "$engine" in
        clickhouse) if curl -fsS --max-time 1 http://127.0.0.1:58123/ping >/dev/null; then ready=true; fi ;;
        quest) if curl -fsS --max-time 1 -u "parity_history:$PARITY_HISTORY_LAB_PASSWORD" -G --data-urlencode 'query=select 1' http://127.0.0.1:59000/exec >/dev/null; then ready=true; fi ;;
        timescale) if "${compose[@]}" exec -T timescale pg_isready -h 127.0.0.1 -U parity_history >/dev/null; then ready=true; fi ;;
    esac
    if "$ready"; then break; fi
    sleep 1
done
"$ready"

trial() {
    local name=$1
    shift
    /usr/bin/time -v -o "$run/$name.client.txt" timeout --kill-after=5 1200 "$bin" "$@" \
        > "$run/$name.jsonl" 2> "$run/$name.stderr"
}

trial init init "$engine"
trial load load "$engine" --observations "$observations" --candles "$candles" --batch "$batch" --rate "$rate"
trial verify verify "$engine" --observations "$observations" --candles "$candles"
for n in 100 500 1000 5000 10000 100000; do
    if ((n <= 1000)); then lane=1; else lane=14; fi
    trial "chart-$n" read "$engine" --series "$lane" --count "$n" --samples 30
done
for shape in replay trades quotes depth index open-interest session-volume; do
    trial "raw-$shape" read "$engine" --shape "$shape" --count 100 --samples 50 --observation-prefix "$observations"
done
for readers in 1 10 50 100; do
    trial "warm-$readers" read "$engine" --series 1 --count 1000 --samples 100 --readers "$readers"
done
trial writer append "$engine" --start "$observations" --rows 200000 --batch "$batch" --rate 10000 &
writer=$!
trial concurrent-chart read "$engine" --series 1 --count 1000 --samples 400 --readers 10
wait "$writer"
writer=
trial verify-after-append verify "$engine" --observations "$((observations+200000))" --candles "$candles"
du -ab "$PARITY_HISTORY_LAB_DISK/$engine" > "$run/disk-logical.txt"
du -ak "$PARITY_HISTORY_LAB_DISK/$engine" > "$run/disk-allocated-kib.txt"
# A container-process loss checks local acknowledged recovery, not power loss.
"${compose[@]}" kill -s SIGKILL "$engine" > "$run/crash.log" 2>&1
SECONDS=0
"${compose[@]}" up -d "$engine" >> "$run/crash.log" 2>&1
for attempt in {1..30}; do
    if trial "recovery-$attempt" verify "$engine" --observations "$((observations+200000))" --candles "$candles"; then
        printf '{"stage":"process_recovery","elapsed_seconds":%d,"attempts":%d}\n' "$SECONDS" "$attempt" > "$run/recovery-summary.json"
        break
    fi
    sleep 1
done
test -s "$run/recovery-summary.json"
