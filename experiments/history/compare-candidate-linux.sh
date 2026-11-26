#!/usr/bin/env bash
set -Eeuo pipefail
engine=$1 mode=$2 rows=$3 candles=$4 bin=$5 out=$6
compose=(docker compose -f experiments/history/compose.yaml -f experiments/history/compose.ci.yaml --profile "$engine")
sampler= writer= db_pid= paused=
performance_failed=0
cleanup() {
    [[ -z "$writer" ]] || kill "$writer" 2>/dev/null || true
    [[ -z "$sampler" ]] || kill "$sampler" 2>/dev/null || true
    [[ -z "$paused" ]] || docker unpause "$paused" >/dev/null 2>&1 || true
    "${compose[@]}" logs --no-color --tail 80 "$engine" > "$out/engine.log" 2>&1 || true
    if [[ "$engine" == clickhouse && -n "$db_pid" ]]; then
        docker cp "$db_pid:/var/log/clickhouse-server/clickhouse-server.err.log" \
            "$out/clickhouse-error.log" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 124' TERM
trap 'printf "Failed line %s with exit %s\n" "$LINENO" "$?" >&2' ERR
ch() {
    curl --silent --show-error --fail-with-body --max-time 150 \
        --user "parity_history:$PARITY_HISTORY_LAB_PASSWORD" --data-binary "$1" http://127.0.0.1:58123/
}
quest() {
    curl --silent --show-error --fail-with-body --max-time 45 -G \
        --user "parity_history:$PARITY_HISTORY_LAB_PASSWORD" \
        --data-urlencode "query=$1" http://127.0.0.1:59000/api/v1/sql/execute
}
pg() {
    "${compose[@]}" exec -T -e PGPASSWORD="$PARITY_HISTORY_LAB_PASSWORD" timescale \
        psql -XAtq -v ON_ERROR_STOP=1 -h 127.0.0.1 -U parity_history -d "$1" -c "$2"
}
ready() {
    for _ in {1..40}; do
        case "$engine" in
            clickhouse) if ch 'SELECT 1' >/dev/null 2>&1; then return; fi ;;
            timescale) if pg postgres 'SELECT 1' >/dev/null 2>&1; then return; fi ;;
            quest) if quest 'SELECT 1' >/dev/null 2>&1; then return; fi ;;
        esac
        sleep 1
    done
    printf '%s readiness timed out\n' "$engine" >&2
    return 1
}
trial() {
    local label=$1
    shift
    printf '%q ' "$@" >> "$out/commands.txt"
    printf '\n' >> "$out/commands.txt"
    /usr/bin/time -v -o "$out/$label.client.txt" timeout --kill-after=5 720 "$bin" "$@" \
        > "$out/$label.jsonl" 2> "$out/$label.stderr"
}
snapshot() {
    local label=$1
    case "$engine" in
    clickhouse)
            ch "SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes, sum(data_compressed_bytes) AS compressed, sum(data_uncompressed_bytes) AS uncompressed FROM system.parts WHERE active AND database='parity_history' GROUP BY table FORMAT JSONEachRow" > "$out/parts-$label.jsonl"
            ;;
        timescale)
            pg postgres "SELECT row_to_json(t) FROM (SELECT hypertable_name, hypertable_size(format('%I.%I',hypertable_schema,hypertable_name)::regclass) AS bytes FROM timescaledb_information.hypertables) t" > "$out/parts-$label.jsonl"
            pg postgres "SELECT json_build_object('wal_files',count(*),'wal_bytes',sum(size)) FROM pg_ls_waldir()" > "$out/wal-$label.json"
            ;;
        quest)
            quest 'SELECT * FROM wal_tables()' > "$out/wal-$label.json"
            for table in history_observations history_candles; do
                quest "SELECT sum(diskSize) AS bytes FROM table_partitions('$table')" \
                    > "$out/parts-${table#history_}-$label.json"
            done
            ;;
    esac
    "${compose[@]}" exec -T "$engine" sh -c 'du -sk "$1"' sh "$data" > "$out/disk-$label.txt"
}
visible() {
    local label=$1 expected=$2
    for _ in {1..60}; do
        if trial "$label" count "$engine" && python3 -c \
            'import json,sys; sys.exit(json.load(open(sys.argv[1]))["observation_count"] != int(sys.argv[2]))' \
             "$out/$label.jsonl" "$expected"; then return; fi
        sleep 1
    done
    printf '%s did not reach expected visibility %s\n' "$label" "$expected" >&2
    return 1
}
interrupted_prefix() {
    local label=$1 batch=$2
    python3 -c '
import json, sys
receipts = [json.loads(line)["acknowledged_inputs"] for line in open(sys.argv[1])]
batch = int(sys.argv[2])
assert receipts == list(range(100, max(receipts, default=0)+1, 100)) and 0 < max(receipts, default=0) < batch
print(max(receipts))
' "$out/$label.jsonl" "$batch"
}
count_at_least() {
    local label=$1 expected=$2 observed=0
    for _ in {1..60}; do
        trial "$label" count "$engine"
        observed=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["observation_count"])' "$out/$label.jsonl")
        if ((observed >= expected)); then
            printf '%s\n' "$observed"
            return 0
        fi
        sleep 1
    done
    return 1
}
quest_volume_root() {
    local volume="${COMPOSE_PROJECT_NAME}_quest-data" metadata path
    path="$docker_root/volumes/$volume/_data"
    metadata=$(docker volume inspect --format '{{.Driver}}|{{.Mountpoint}}|{{index .Labels "com.docker.compose.project"}}' "$volume")
    [[ "$metadata" == "local|$path|$COMPOSE_PROJECT_NAME" ]] || return 1
    [[ "$(sudo -n realpath -e "$path")" == "$path" ]] || return 1
    printf '%s\n' "$path"
}
compare_chart_window() {
    trial chart-window-oracle verify-chart-window "$engine" --candles "$candles"
    local from until original bounded from_expr until_expr query variant sample
    read -r from until <<< "$(python3 -c 'import json,sys; x=json.load(open(sys.argv[1])); print(x["from_us"],x["until_us"])' "$out/chart-window-oracle.jsonl")"
    [[ "$from" =~ ^[0-9]+$ && "$until" =~ ^[0-9]+$ ]]
    trial chart-window-unbounded read "$engine" --series 1 --count 1000 --samples 200
    trial chart-window-bounded read "$engine" --series 1 --count 1000 --samples 200 \
        --from-us "$from" --until-us "$until"
    case "$engine" in
        clickhouse)
            original='parity_history.history_candles FINAL'
            from_expr="fromUnixTimestamp64Micro($from,'UTC')"
            until_expr="fromUnixTimestamp64Micro($until,'UTC')"
            ;;
        timescale)
            original='history_candles'
            from_expr="TIMESTAMPTZ 'epoch' + $from * INTERVAL '1 microsecond'"
            until_expr="TIMESTAMPTZ 'epoch' + $until * INTERVAL '1 microsecond'"
            pg postgres "SHOW max_locks_per_transaction; SHOW plan_cache_mode" > "$out/plan-config.txt"
            ;;
        quest)
            original='history_candles'
            from_expr="CAST($from AS TIMESTAMP)"
            until_expr="CAST($until AS TIMESTAMP)"
            ;;
    esac
    local projection='ts,id,rev,series,kind,ticks,units,detail'
    local head="SELECT $projection FROM (SELECT $projection,row_number() OVER (PARTITION BY ts,id ORDER BY rev DESC) AS rank FROM $original WHERE series=1"
    local tail=') AS history_page WHERE rank=1 AND kind=1 ORDER BY ts DESC,id DESC LIMIT 1000'
    bounded="$head AND ts >= $from_expr AND ts < $until_expr$tail"
    original="$head$tail"
    for sample in {1..12}; do
        for variant in unbounded bounded; do
            if [[ "$variant" == bounded ]]; then query=$bounded; else query=$original; fi
            case "$engine" in
                timescale)
                    pg postgres "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, VERBOSE, FORMAT JSON) $query" | \
                        python3 experiments/history/chart-plan.py "$variant" "$sample" "$out" >> "$out/chart-server-plan.jsonl"
                    ;;
                quest)
                    curl --silent --show-error --fail --max-time 25 -G \
                        --user "parity_history:$PARITY_HISTORY_LAB_PASSWORD" --data-urlencode timings=true \
                        --data-urlencode "query=$query" http://127.0.0.1:59000/api/v1/sql/execute | \
                        python3 -c 'import json,sys; r=json.load(sys.stdin); assert len(r["dataset"])==1000; print(json.dumps({"variant":sys.argv[1],"rows":1000,"timings":r["timings"]}))' \
                        "$variant" >> "$out/chart-server-plan.jsonl"
                    ;;
                clickhouse)
                    curl --silent --show-error --fail --max-time 25 --user "parity_history:$PARITY_HISTORY_LAB_PASSWORD" \
                        --header "X-ClickHouse-Query-Id: chart-window-$variant-$sample" \
                        --data-binary "$query FORMAT Null" http://127.0.0.1:58123/ >/dev/null
                    ;;
            esac
        done
        if [[ "$engine" == timescale ]]; then
            for variant in custom generic; do
                pg postgres "SET plan_cache_mode=force_${variant}_plan; PREPARE history_page(timestamptz,timestamptz) AS $head AND ts >= \$1 AND ts < \$2$tail; EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, VERBOSE, FORMAT JSON) EXECUTE history_page($from_expr,$until_expr)" | \
                    python3 experiments/history/chart-plan.py "$variant" "$sample" "$out" >> "$out/chart-server-plan.jsonl"
            done
        fi
    done
    if [[ "$engine" == clickhouse ]]; then
        ch 'SYSTEM FLUSH LOGS' >/dev/null
        ch "SELECT query_id,query_duration_ms,read_rows,read_bytes,result_rows,memory_usage FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'chart-window-') ORDER BY query_id FORMAT JSONEachRow" > "$out/chart-server-plan.jsonl"
    fi
}
scoped_maintenance() {
    local pg_db=$1 chunk from_us until_us retained_from retained_until started_ns
    started_ns=$(date +%s%N)
    case "$engine" in
        clickhouse)
            ch 'OPTIMIZE TABLE parity_history_restore.history_candles PARTITION 200501 FINAL'
            ch "SELECT sum(rows),sum(bytes_on_disk),sum(data_uncompressed_bytes) FROM system.parts WHERE active AND database='parity_history_restore' AND table='history_candles' AND partition='200501'" > "$out/compressed-partition.txt"
            ;;
        timescale)
            chunk=$(pg "$pg_db" 'SELECT tableoid::regclass::text FROM history_candles WHERE id=15 AND rev=1')
            [[ "$chunk" =~ ^_timescaledb_internal\._hyper_[0-9]+_[0-9]+_chunk$ ]]
            pg "$pg_db" "ALTER TABLE history_candles SET (timescaledb.enable_columnstore=true,timescaledb.segmentby='series',timescaledb.orderby='ts DESC,id DESC,rev DESC')"
            pg "$pg_db" "CALL convert_to_columnstore('$chunk')"
            pg "$pg_db" "SELECT * FROM chunk_compression_stats('history_candles') WHERE chunk_name=split_part('$chunk','.',2)" > "$out/compressed-partition.txt"
            ;;
        quest)
            quest "ALTER TABLE history_candles CONVERT PARTITION TO PARQUET LIST '2005-01'"
            for _ in {1..40}; do
                quest "SELECT isParquet,diskSize FROM table_partitions('history_candles') WHERE name='2005-01'" > "$out/compressed-partition.json"
                if python3 -c 'import json,sys; d=json.load(open(sys.argv[1]))["dataset"]; sys.exit(not (len(d)==1 and d[0][0] is True))' \
                    "$out/compressed-partition.json"; then break; fi
                sleep 1
            done
            python3 -c 'import json,sys; assert json.load(open(sys.argv[1]))["dataset"][0][0] is True' "$out/compressed-partition.json"
            ;;
    esac
    printf '{"stage":"maintenance","elapsed_ms":%d}\n' "$((($(date +%s%N)-started_ns)/1000000))" \
        > "$out/maintenance-summary.json"
    trial compressed-verify verify "$engine" --observations "$rows" --candles "$candles"
    trial compressed-correction amend-probe "$engine"
    from_us=$(date -u -d '2005-01-01' +%s)000000
    until_us=$(date -u -d '2005-02-01' +%s)000000
    local drop_sql=''
    if [[ "$engine" == timescale ]]; then
        until_us=$(pg "$pg_db" "SELECT (extract(epoch FROM range_end)*1000000)::bigint FROM timescaledb_information.chunks WHERE chunk_name=split_part('$chunk','.',2)")
        [[ "$until_us" =~ ^[0-9]+$ ]]
        drop_sql="SELECT drop_chunks('history_candles',older_than=>TIMESTAMPTZ 'epoch' + $until_us * INTERVAL '1 microsecond')"
    fi
    local -a reader=(read "$engine" --series 6 --count 100 --samples 120 --readers 5)
    if ((candles >= 50000)); then
        trial retention-window-oracle verify-chart-window "$engine" --candles "$candles" --series 14
        read -r retained_from retained_until <<< "$(python3 -c 'import json,sys; x=json.load(open(sys.argv[1])); print(x["from_us"],x["until_us"])' "$out/retention-window-oracle.jsonl")"
        ((retained_from >= until_us && retained_until > retained_from))
        reader=(read "$engine" --series 14 --count 1000 --samples 120 --readers 5
            --from-us "$retained_from" --until-us "$retained_until")
    fi
    trial retention-readers "${reader[@]}" &
    writer=$!
    sleep 0.2
    local delete_exit=0 reader_exit=0
    started_ns=$(date +%s%N)
    case "$engine" in
        clickhouse) ch 'ALTER TABLE parity_history_restore.history_candles DROP PARTITION 200501' > "$out/retention-operation.txt" ;;
        timescale) pg "$pg_db" "$drop_sql" > "$out/retention-operation.txt" 2> "$out/retention-operation.stderr" || delete_exit=$? ;;
        quest) quest "ALTER TABLE history_candles DROP PARTITION LIST '2005-01'" > "$out/retention-operation.txt" ;;
    esac
    printf '{"stage":"scoped_delete","elapsed_ms":%d,"first_exit":%d}\n' \
        "$((($(date +%s%N)-started_ns)/1000000))" "$delete_exit" > "$out/retention-timing.json"
    wait "$writer" || reader_exit=$?
    writer=
    if ((delete_exit || reader_exit)); then
        printf '{"stage":"concurrent_retention","delete_exit":%d,"reader_exit":%d}\n' "$delete_exit" "$reader_exit" >> "$out/performance-failures.jsonl"
        performance_failed=1
    fi
    if ((delete_exit)); then
        pg "$pg_db" "$drop_sql" > "$out/retention-after-reader-drain.txt"
    fi
    trial retention verify-retention "$engine" --candles "$candles" --from-us "$from_us" --until-us "$until_us"
    if ((candles >= 50000)); then
        trial retained-chart verify-chart-window "$engine" --candles "$candles" --series 14
    fi
    visible retained-observations "$rows"
}

case "$engine" in
    clickhouse) data=/var/lib/clickhouse; expected_version=26.8.47.5 ;;
    timescale) data=/var/lib/postgresql; expected_version=2.32.1 ;;
    quest) data=/var/lib/questdb; expected_version=10.2.0 ;;
    *) exit 2 ;;
esac
"${compose[@]}" config --images > "$out/images.txt"
"${compose[@]}" up -d "$engine"
db_pid=$("${compose[@]}" ps -q "$engine")
docker inspect --format '{"image_id":"{{.Image}}","image_pin":"{{.Config.Image}}","memory_bytes":{{.HostConfig.Memory}},"nano_cpus":{{.HostConfig.NanoCpus}}}' \
    "$db_pid" > "$out/limits.json"
docker_root=$(docker info --format '{{.DockerRootDir}}')
parent=$$
(
    while kill -0 "$parent" 2>/dev/null; do
        printf '{"sample_unix_seconds":%s}\n' "$(date +%s.%N)"
        docker stats --no-stream --format '{{json .}}' "$db_pid" || true
        df -PB1 "$docker_root" | awk 'NR == 2 {printf "{\"free_disk_bytes\":%s}\n",$4}'
        free=$(df -PB1 "$docker_root" | awk 'NR == 2 {print $4}')
        if ((free < 4*1024**3)); then
            printf 'Free disk safety floor crossed\n' >&2
            kill -TERM "$parent"
            break
        fi
        sleep 5
    done
) > "$out/resources.jsonl" 2> "$out/resources.stderr" &
sampler=$!
ready
trial init init "$engine"
case "$engine" in
    clickhouse)
        ch 'SELECT version()' > "$out/version.txt"
            ch "SELECT name,value FROM system.merge_tree_settings WHERE name IN ('fsync_after_insert','fsync_part_directory') FORMAT JSONEachRow" > "$out/durability-defaults.jsonl"
            ch "SELECT name,create_table_query FROM system.tables WHERE database='parity_history' FORMAT JSONEachRow" > "$out/schema.jsonl"
        ch 'SYSTEM STOP MERGES parity_history.history_observations' >/dev/null
        ch 'SYSTEM STOP MERGES parity_history.history_candles' >/dev/null
        # In full runs permit merges during the load. Suspend them only for
        # the bounded post-load retry probe, to avoid stressing metadata artificially.
        if [[ "$mode" != smoke ]]; then
            ch 'SYSTEM START MERGES parity_history.history_observations' >/dev/null
            ch 'SYSTEM START MERGES parity_history.history_candles' >/dev/null
        fi
        ;;
    timescale)
        pg postgres "SELECT extversion FROM pg_extension WHERE extname='timescaledb'" > "$out/version.txt"
        pg postgres "SHOW synchronous_commit; SHOW fsync; SHOW full_page_writes" > "$out/durability.txt"
        ;;
    quest) quest 'SELECT build()' > "$out/version.txt" ;;
esac
grep -F "$expected_version" "$out/version.txt" >/dev/null

# Run exact values, replay and both candle access paths before timing reads.
rate=100000
batch=1000
if [[ "$mode" == smoke ]]; then rate=10000; fi
trial load load "$engine" --observations "$rows" --candles "$candles" --batch "$batch" --rate "$rate"
trial verify verify "$engine" --observations "$rows" --candles "$candles"

if [[ "$engine" == clickhouse ]]; then
    ch 'SYSTEM STOP MERGES parity_history.history_observations' >/dev/null
    trial replay-pre-merge append "$engine" --start 0 --rows 100 --batch 100
    if [[ "$mode" == recovery ]]; then
        ch 'SYSTEM STOP MERGES parity_history.history_candles' >/dev/null
        trial replay-readable-tail append "$engine" --start "$((rows-100))" --rows 100 --batch 100
        trial unmerged-read-paths probe-unmerged-reads "$engine" --observations "$rows" --candles "$candles"
        ch 'SELECT count() FROM parity_history.history_candles' > "$out/physical-candles-pre-merge.txt"
    fi
    ch 'SELECT count() FROM parity_history.history_observations' > "$out/physical-count-pre-merge.txt"
    visible logical-count-pre-merge "$rows"
    trial reads-pre-merge read "$engine" --shape replay --count 100 --samples 40 --observation-prefix "$rows"
    ch 'SYSTEM START MERGES parity_history.history_observations' >/dev/null
    ch 'SYSTEM START MERGES parity_history.history_candles' >/dev/null
fi
snapshot before

if [[ "$mode" == recovery || "$mode" == query ]]; then
    set +e
    (set -e; compare_chart_window)
    status=$?
    set -e
    if ((status)); then
        printf '{"stage":"bounded_chart_comparison","exit_code":%d}\n' "$status" >> "$out/performance-failures.jsonl"
        performance_failed=1
    fi
fi
if [[ "$mode" == query ]]; then
    if [[ "$engine" == timescale ]]; then scoped_maintenance postgres; fi
    exit "$performance_failed"
fi

chart_rows=1000
if [[ "$mode" == smoke ]]; then chart_rows=100; fi
trial chart read "$engine" --series 1 --count "$chart_rows" --samples 40
trial raw-replay read "$engine" --shape replay --count 100 --samples 30 --observation-prefix "$rows"

if [[ "$mode" == standard || "$mode" == extended ]]; then
    chart_base="FROM (SELECT ts,id,rev,series,kind,ticks,units,detail,row_number() OVER (PARTITION BY ts,id ORDER BY rev DESC) AS rank FROM history_candles WHERE series=1) AS history_page WHERE rank=1 AND kind=1 ORDER BY ts DESC,id DESC LIMIT 1000"
    for sample in {1..12}; do
        case "$engine" in
            timescale)
                pg postgres "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) SELECT ts,id,rev,series,kind,ticks,units,detail $chart_base" | \
                    python3 -c 'import json,sys; p=json.load(sys.stdin)[0]; plan=p["Plan"]; print(json.dumps({k:p[k] for k in ("Planning Time","Execution Time")} | {k:plan[k] for k in ("Actual Rows","Shared Hit Blocks","Shared Read Blocks")}))' \
                    >> "$out/server-chart.jsonl"
                ;;
            quest)
                curl --silent --show-error --fail --max-time 25 -G \
                    --user "parity_history:$PARITY_HISTORY_LAB_PASSWORD" --data-urlencode timings=true \
                    --data-urlencode "query=SELECT ts,id,rev,series,kind,ticks,units,detail $chart_base" \
                    http://127.0.0.1:59000/api/v1/sql/execute | \
                    python3 -c 'import json,sys; reply=json.load(sys.stdin); print(json.dumps({"rows":len(reply["dataset"]),"timings":reply["timings"]}))' >> "$out/server-chart.jsonl"
                ;;
            clickhouse)
                query="SELECT ts,id,rev,series,kind,ticks,units,detail $chart_base FORMAT Null"
                query=$(printf '%s' "$query" | sed 's/FROM history_candles WHERE/FROM parity_history.history_candles FINAL WHERE/')
                curl --silent --show-error --fail --max-time 25 --user "parity_history:$PARITY_HISTORY_LAB_PASSWORD" \
                    --header "X-ClickHouse-Query-Id: history-chart-server-$sample" \
                    --data-binary "$query" http://127.0.0.1:58123/ >/dev/null
                ;;
        esac
    done
    if [[ "$engine" == clickhouse ]]; then
        ch 'SYSTEM FLUSH LOGS' >/dev/null
        ch "SELECT query_id,query_duration_ms,read_rows,read_bytes,result_rows,memory_usage FROM system.query_log WHERE type='QueryFinish' AND startsWith(query_id,'history-chart-server-') ORDER BY query_id FORMAT JSONEachRow" > "$out/server-chart.jsonl"
    fi
    for shape in trades quotes depth index open-interest session-volume; do
        trial "raw-$shape" read "$engine" --shape "$shape" --count 100 --samples 50 --observation-prefix "$rows"
    done
    for count in 100 500 1000 5000 10000 100000; do
        lane=1
        samples=50
        if ((count>1000 && candles>42000)); then lane=14; fi
        if ((count>=10000)); then samples=5; fi
        trial "chart-$count" read "$engine" --series "$lane" --count "$count" --samples "$samples"
    done
    trial chart-repeat read "$engine" --series 1 --count 1000 --samples 200
    addition=20000
    readers=5
    if [[ "$mode" == extended ]]; then addition=100000; readers=10; fi
    trial writer append "$engine" --start "$rows" --rows "$addition" --batch 1000 --rate 10000 &
    writer=$!
    trial concurrent-chart read "$engine" --series 1 --count 1000 --samples 200 --readers "$readers"
    wait "$writer"
    writer=
    rows=$((rows+addition))
    visible concurrent-visible "$rows"
    trial burst append "$engine" --start "$rows" --rows 125000 --batch 1000 --rate 500000
    rows=$((rows+125000))
    visible burst-visible "$rows"
    if [[ "$mode" == extended ]]; then
        for profile in '100 10000' '1000 50000' '5000 100000' '10000 250000'; do
            read -r profile_batch profile_rate <<< "$profile"
            trial "ingest-$profile_batch-$profile_rate" append "$engine" --start "$rows" --rows 100000 \
                --batch "$profile_batch" --rate "$profile_rate"
            rows=$((rows+100000))
            visible "visible-$profile_batch-$profile_rate" "$rows"
        done
        for population in 1 10 50 100; do
            status=0
            trial "chart-readers-$population" read "$engine" --series 1 --count 1000 --samples 30 \
                --readers "$population" || status=$?
            if ((status)); then
                printf '{"readers":%d,"exit_code":%d}\n' "$population" "$status" >> "$out/performance-failures.jsonl"
                performance_failed=1
            fi
        done
    fi
fi

# Create a deliberate ambiguous at-least-once application receipt. The server
# actually accepted this batch. The client exits before recording a receipt.
status=0
trial discard-receipt discard-receipt "$engine" --start "$rows" || status=$?
[[ "$status" == 75 ]]
visible ambiguous-visible "$((rows+100))"
trial uncertain-replay append "$engine" --start "$rows" --rows 200 --batch 100
rows=$((rows+200))
visible replay-visible "$rows"
if [[ "$mode" != smoke ]]; then
    status=0
    timeout --kill-after=2 2s "$bin" append "$engine" --start "$rows" --rows 3000 \
        --batch 100 --rate 1000 --checkpoint-every 100 \
        > "$out/interrupted.jsonl" 2> "$out/interrupted.stderr" || status=$?
    [[ "$status" == 124 ]]
    acknowledged=$(interrupted_prefix interrupted 3000)
    interrupted_visible=$(count_at_least interrupted-visible "$((rows+acknowledged))")
    ((interrupted_visible <= rows + acknowledged + 100))
    trial interrupted-prefix verify-observation-range "$engine" --start "$rows" --rows "$((interrupted_visible-rows))"
    printf '{"stage":"writer_interruption","acknowledged":%d,"visible_before_replay":%d,"client_exit_code":%d}\n' \
        "$acknowledged" "$((interrupted_visible-rows))" "$status" > "$out/interrupted-summary.json"
    trial recover-interrupted append "$engine" --start "$rows" --rows 3000 --batch 100 --rate 1000
    rows=$((rows+3000))
    visible interrupted-replay-visible "$rows"

    python3 experiments/history/drop-receipt-linux.py "$engine" "$bin" "$rows" \
        > "$out/wire-receipt.jsonl" 2> "$out/wire-receipt.stderr"
    visible wire-receipt-visible "$((rows+100))"
    trial wire-receipt-replay append "$engine" --start "$rows" --rows 200 --batch 100
    rows=$((rows+200))
    visible wire-replay-visible "$rows"
fi

begin=$(date +%s)
if [[ "$mode" == extended || "$mode" == recovery ]]; then
    trial crash-writer append "$engine" --start "$rows" --rows 4000 --batch 100 --rate 1000 --checkpoint-every 100 &
    writer=$!
    for _ in {1..50}; do
        if grep -q acknowledged_inputs "$out/crash-writer.jsonl" 2>/dev/null; then break; fi
        sleep 0.04
    done
    grep -q acknowledged_inputs "$out/crash-writer.jsonl"
fi
"${compose[@]}" kill -s SIGKILL "$engine"
if [[ "$mode" == extended || "$mode" == recovery ]]; then
    status=0
    wait "$writer" || status=$?
    writer=
    ((status != 0))
    acknowledged=$(interrupted_prefix crash-writer 4000)
fi
"${compose[@]}" up -d "$engine"
ready
if [[ "$mode" == extended || "$mode" == recovery ]]; then
    survived=$(count_at_least crash-visible "$((rows+acknowledged))")
    ((survived <= rows + acknowledged + 100))
    trial crash-prefix verify-observation-range "$engine" --start "$rows" --rows "$((survived-rows))"
    printf '{"stage":"server_crash_during_write","acknowledged":%d,"visible_before_replay":%d,"client_exit_code":%d}\n' \
        "$acknowledged" "$((survived-rows))" "$status" > "$out/crash-summary.json"
    trial recover-server-crash append "$engine" --start "$rows" --rows 4000 --batch 100 --rate 1000
    rows=$((rows+4000))
fi
visible restart-visible "$rows"
trial recovery verify "$engine" --observations "$rows" --candles "$candles"
printf '{"stage":"process_recovery","seconds":%d,"verified_rows":%d}\n' "$(( $(date +%s)-begin ))" "$rows" \
    > "$out/recovery-summary.json"
snapshot after
if [[ "$mode" == smoke ]]; then exit 0; fi
backup_start=$(date +%s)
case "$engine" in
    clickhouse)
        archive=/var/lib/clickhouse/backups/history
        ch "BACKUP DATABASE parity_history TO File('$archive')" > "$out/backup.txt"
        bytes=$("${compose[@]}" exec -T "$engine" du -sb "$archive" | awk '{print $1}')
        ;;
    timescale)
        "${compose[@]}" exec -T -e PGPASSWORD="$PARITY_HISTORY_LAB_PASSWORD" timescale \
            pg_dump -Fc -h 127.0.0.1 -U parity_history -d postgres > "$out/history.pgdump"
        bytes=$(stat -c %s "$out/history.pgdump")
        sha256sum "$out/history.pgdump" | cut -d ' ' -f 1 > "$out/backup-sha256.txt"
        ;;
    quest)
        quest 'CHECKPOINT CREATE' > "$out/backup.txt"
        quest 'SELECT * FROM checkpoint_status()' >> "$out/backup.txt"
        # Keep housekeeping and system files stable throughout the sparse copy.
        volume_root=$(quest_volume_root)
        paused=$db_pid
        docker pause "$paused" > "$out/archive-pause.txt"
        saved=0
        sudo -n tar --sparse --numeric-owner -C "$volume_root" -cf - . \
            > "$out/history.tar" 2> "$out/backup.stderr" || saved=$?
        docker unpause "$paused" >> "$out/archive-pause.txt"
        paused=
        quest 'CHECKPOINT RELEASE' >> "$out/backup.txt"
        ((saved==0))
        bytes=$(stat -c %s "$out/history.tar")
        tar -tf "$out/history.tar" | awk '/^\.\/\.checkpoint\// {checkpoint++} /^\.\/db\// {database++} END {print "checkpoint_entries=" checkpoint, "database_entries=" database; exit !(checkpoint && database)}' \
            > "$out/backup-layout.txt"
        sha256sum "$out/history.tar" | cut -d ' ' -f 1 > "$out/backup-sha256.txt"
        ;;
esac
printf '{"stage":"backup","seconds":%d,"bytes":%d}\n' "$(( $(date +%s)-backup_start ))" "$bytes" > "$out/backup-summary.json"

restore_start=$(date +%s)
case "$engine" in
    clickhouse)
        ch "RESTORE DATABASE parity_history AS parity_history_restore FROM File('$archive') ASYNC" > "$out/restore.txt"
        read -r restore_id _ < "$out/restore.txt"
        [[ "$restore_id" =~ ^[0-9a-f-]{36}$ ]]
        restore_status=
        for _ in {1..90}; do
            reply=$(ch "SELECT status,files_read,bytes_read,error FROM system.backups WHERE id='$restore_id' FORMAT TabSeparated")
            printf '%s\t%s\n' "$(date -u +%FT%TZ)" "$reply" >> "$out/restore-progress.txt"
            read -r restore_status _ <<< "$reply"
            case "$restore_status" in
                RESTORED) break ;;
                RESTORING|'') sleep 5 ;;
                *) printf 'Restore reported %s\n' "$restore_status" >&2; exit 1 ;;
            esac
        done
        [[ "$restore_status" == RESTORED ]]
        export PARITY_HISTORY_LAB_RESTORED=1
        ;;
    timescale)
        pg postgres "CREATE DATABASE parity_history_restore TEMPLATE template0"
        pg parity_history_restore "CREATE EXTENSION IF NOT EXISTS timescaledb; SELECT timescaledb_pre_restore()"
        "${compose[@]}" exec -T -e PGPASSWORD="$PARITY_HISTORY_LAB_PASSWORD" timescale \
            pg_restore --exit-on-error -h 127.0.0.1 -U parity_history -d parity_history_restore < "$out/history.pgdump"
        pg parity_history_restore "SELECT timescaledb_post_restore()"
        export PARITY_HISTORY_LAB_RESTORED=1
        ;;
    quest)
        "${compose[@]}" logs --no-color --tail 80 quest > "$out/primary-engine.log" 2>&1
        "${compose[@]}" stop quest
        export COMPOSE_PROJECT_NAME="$COMPOSE_PROJECT_NAME-restore"
        "${compose[@]}" create quest
        volume_root=$(quest_volume_root)
        sudo -n tar --extract --numeric-owner --preserve-permissions -C "$volume_root" -f "$out/history.tar"
        sudo -n touch "$volume_root/_restore"
        "${compose[@]}" up -d quest
        ready
        "${compose[@]}" exec -T quest sh -c 'test ! -e /var/lib/questdb/_restore'
        ;;
esac
visible restore-visible "$rows"
trial restored verify "$engine" --observations "$rows" --candles "$candles"
printf '{"stage":"restore","seconds":%d,"verified_rows":%d}\n' \
    "$(( $(date +%s)-restore_start ))" "$rows" > "$out/restore-summary.json"

if [[ "$mode" == extended || "$mode" == recovery ]]; then
    scoped_maintenance parity_history_restore
fi
exit "$performance_failed"
