#!/usr/bin/env bash
## Load test of the offline messages plugin, with EMQX, the database and the load client pinned
## to separate CPUs.
##
## Usage:
##   [NODES=3] load.sh up <mysql|postgresql|redis> [jq filter applied to the backend config]
##   load.sh run <name> [omp_load key=value ...]
##   load.sh down
##
## `up` starts the database and an EMQX release built from this tree, and enables one backend
## for offline/#. `run` runs omp_load.erl once and writes <name>.result, <name>.stats and
## <name>.metrics to $OUT. Build the release and the plugin first, as for smoke.sh.
## With NODES=3, `up` starts a cluster of three EMQX nodes on the CPUs in CPU_NODES, and `run`
## spreads the clients over the nodes.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../../.." && pwd)"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PLUGIN_APP="emqx_offline_messages"
PLUGIN="$PLUGIN_APP-$(tr -d '[:space:]' < "$ROOT_DIR/plugins/$PLUGIN_APP/VERSION")"
REL_DIR="${EMQX_REL_DIR:-$ROOT_DIR/_build/emqx-enterprise/rel/emqx}"
OUT="${OUT:-${TMPDIR:-/tmp}/omp-load}"
NET=omp-load
CPU_EMQX="${CPU_EMQX:-2,3,10,11}"
CPU_NODES="${CPU_NODES:-1,9 2,10 3,11}"
CPU_DB="${CPU_DB:-4,12}"
CPU_LOAD="${CPU_LOAD:-5,6,13,14}"
API_PORT="${API_PORT:-58183}"
BASE_URL="http://127.0.0.1:$API_PORT"
IFS=: read -r API_KEY API_SECRET < "$SCRIPT_DIR/../bootstrap-api-keys.txt"

# shellcheck disable=SC1091
source "$ROOT_DIR/env.sh"
mkdir -p "$OUT"

api() {
    curl -sS -f -u "$API_KEY:$API_SECRET" -H 'content-type: application/json' "$@"
}

wait_for() {
    local attempts=120
    while ((attempts > 0)); do
        if "$@" >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
        ((attempts--))
    done
    echo "timeout: $*" >&2
    exit 1
}

backend() {
    cat "$OUT/backend"
}

nodes() {
    cat "$OUT/nodes"
}

is_configured_everywhere() {
    local n
    for n in $(seq 1 "$(nodes)"); do
        test "$(docker exec "$(node_container "$n")" /opt/emqx/bin/emqx eval \
            "emqx_omp:config($1) =/= undefined.")" = true || return 1
    done
}

is_cluster() {
    test "$(emqx_eval 'length(nodes()) + 1.')" = "$1"
}

## The container name of node N.
node_container() {
    if (($1 == 1)); then echo omp-load-emqx; else echo "omp-load-emqx$1"; fi
}

emqx_eval() {
    docker exec omp-load-emqx /opt/emqx/bin/emqx eval "$1"
}

## The plugin counters of every node, one block per node.
all_metrics() {
    local n
    for n in $(seq 1 "$(nodes)"); do
        docker exec "$(node_container "$n")" /opt/emqx/bin/emqx eval \
            "emqx_metrics_worker:get_metrics(emqx_offline_messages_metrics_worker, $(backend))."
    done
}

start_emqx() {
    local n="$1" count="$2" cpus="$3"
    local name=emqx@127.0.0.1 host=emqx cluster=() ports=()
    if ((count > 1)); then
        name="emqx@emqx$n.omp"
        host="emqx$n.omp"
        local seeds
        seeds="$(seq 1 "$count" | sed 's/.*/"emqx@emqx&.omp"/' | paste -sd, -)"
        cluster=(-e EMQX_CLUSTER__DISCOVERY_STRATEGY=static -e "EMQX_CLUSTER__STATIC__SEEDS=[$seeds]"
            -e EMQX_LICENSE__KEY=evaluation)
    fi
    if ((n == 1)); then
        ports=(-p "$API_PORT:18083" --network-alias emqx)
    fi
    docker run -d --name "$(node_container "$n")" --hostname "$host" --network "$NET" \
        --network-alias "$host" --cpuset-cpus "$cpus" "${ports[@]}" \
        --ulimit nofile=1048576:1048576 \
        --tmpfs /opt/emqx/data --tmpfs /opt/emqx/log \
        -v "$REL_DIR:/opt/emqx" \
        -v "$ROOT_DIR/_build/plugins:/plugins" \
        -v "$SCRIPT_DIR/../bootstrap-api-keys.txt:/bootstrap-api-keys.txt:ro" \
        -e "EMQX_NODE_NAME=$name" \
        -e EMQX_NODE__COOKIE=omp-load-secret \
        -e EMQX_SECURITY_PROFILE=legacy \
        -e EMQX_PLUGINS__INSTALL_DIR=/plugins \
        -e EMQX_PLUGINS__STATES="[{name_vsn = \"$PLUGIN\", enable = true}]" \
        -e EMQX_API_KEY__BOOTSTRAP_FILE=/bootstrap-api-keys.txt \
        "${cluster[@]}" \
        "$EMQX_BUILDER" /opt/emqx/bin/emqx foreground >/dev/null
}

start_db() {
    local common=(-d --name omp-load-db --hostname db --network "$NET" --cpuset-cpus "$CPU_DB")
    # Extra server options, for example to change durability settings.
    local extra
    read -r -a extra <<<"${DB_ARGS:-}"
    case "$1" in
        mysql)
            docker run "${common[@]}" -e MYSQL_DATABASE=emqx -e MYSQL_USER=emqx \
                -e MYSQL_PASSWORD=public -e MYSQL_ROOT_PASSWORD=root mysql:8.4 --max-connections=500 \
                "${extra[@]}"
            wait_for docker exec omp-load-db mysql -h 127.0.0.1 -u emqx -ppublic emqx -e 'select 1'
            ;;
        postgresql)
            docker run "${common[@]}" -e POSTGRES_DB=emqx -e POSTGRES_USER=emqx \
                -e POSTGRES_PASSWORD=public postgres:16 -c max_connections=500 "${extra[@]}"
            wait_for docker exec omp-load-db psql -h 127.0.0.1 -U emqx -d emqx -c 'select 1'
            ;;
        redis)
            docker run "${common[@]}" redis:7 redis-server --save "" --appendonly yes \
                --appendfsync everysec --requirepass public "${extra[@]}"
            wait_for docker exec omp-load-db redis-cli -a public PING
            ;;
    esac
}

backend_config() {
    case "$1" in
        mysql) echo '{"host": "db", "port": 3306, "username": "emqx", "password": "public", "database": "emqx", "init_default_schema": true}' ;;
        postgresql) echo '{"host": "db", "port": 5432, "username": "emqx", "password": "public", "database": "emqx", "init_default_schema": true}' ;;
        redis) echo '{"servers": "db:6379", "redis_type": "single", "password": "public"}' ;;
    esac
}

stored_messages() {
    case "$(backend)" in
        mysql) docker exec omp-load-db mysql -N -u emqx -ppublic emqx -e 'select count(*) from mqtt_omp_message' 2>/dev/null ;;
        postgresql) docker exec omp-load-db psql -tA -U emqx -d emqx -c 'select count(*) from mqtt_omp_message' ;;
        redis)
            docker exec omp-load-db sh -c \
                'redis-cli -a public --no-auth-warning --scan --pattern "omp:*:log:*" |
                 while read -r k; do redis-cli -a public --no-auth-warning XLEN "$k"; done |
                 awk "{s+=\$1} END {print s+0}"'
            ;;
    esac
}

up() {
    local name="$1" filter="${2:-.}"
    echo "$name" >"$OUT/backend"
    docker network create "$NET" >/dev/null 2>&1 || true
    start_db "$name"
    local count="${NODES:-1}" n
    echo "$count" >"$OUT/nodes"
    if ((count == 1)); then
        start_emqx 1 1 "$CPU_EMQX"
    else
        local cpus
        read -r -a cpus <<<"$CPU_NODES"
        for n in $(seq 1 "$count"); do
            start_emqx "$n" "$count" "${cpus[$((n - 1))]}"
        done
    fi
    wait_for api "$BASE_URL/api/v5/plugins/$PLUGIN/config"
    # Apply the plugin config after the cluster has formed, so that every node gets it.
    wait_for is_cluster "$count"
    local config
    config="$(api "$BASE_URL/api/v5/plugins/$PLUGIN/config" |
        jq --arg b "$name" --argjson c "$(backend_config "$name")" \
            ".[\$b] += \$c | .[\$b].enable = true | .[\$b].topics = [\"offline/#\"] | .[\$b] |= ($filter)")"
    # The API leaves out a node that is restarting its applications to join the cluster, and
    # that node keeps its old plugin config. Apply the config until every node has it.
    local attempts=10
    until
        api -X PUT "$BASE_URL/api/v5/plugins/$PLUGIN/config" --data "$config" >/dev/null &&
            sleep 3 && is_configured_everywhere "$name"
    do
        ((--attempts > 0)) || { echo "the plugin config did not reach every node" >&2; exit 1; }
        sleep 3
    done
    jq --arg b "$name" '.[$b]' <<<"$config" >"$OUT/config.json"
    sleep 3
    if ((count > 1)); then
        echo "up: $name, $count EMQX nodes on CPUs $CPU_NODES, database on $CPU_DB"
    else
        echo "up: $name, EMQX on CPUs $CPU_EMQX, database on $CPU_DB"
    fi
}

run() {
    local name="$1"
    shift
    mkdir -p "$OUT/ebin"
    docker run --rm -v "$SCRIPT_DIR:/src:ro" -v "$OUT/ebin:/ebin" "$EMQX_BUILDER" \
        erlc -o /ebin /src/omp_load.erl
    cp "$OUT/config.json" "$OUT/$name.config.json"
    all_metrics >"$OUT/$name.metrics.before"
    local containers=(omp-load-db omp-load-client) hosts=() n
    for n in $(seq 1 "$(nodes)"); do
        containers+=("$(node_container "$n")")
        hosts+=("emqx$n.omp")
    done
    if (($(nodes) > 1)); then
        set -- "host=$(IFS=,; echo "${hosts[*]}")" "$@"
    fi
    # Sample the CPU and memory use of each container while the client runs. Each line ends with
    # the Unix time of its sample.
    (
        while true; do
            local now
            now="$(date +%s.%N)"
            docker stats --no-stream --format '{{.Name}} {{.CPUPerc}} {{.MemUsage}}' \
                "${containers[@]}" 2>/dev/null | sed "s/\$/ $now/" || true
        done
    ) >"$OUT/$name.stats" &
    local sampler=$!
    local load_cpus status=0
    load_cpus="$(tr ',' '\n' <<<"$CPU_LOAD" | wc -l)"
    docker run --rm --name omp-load-client --network "$NET" --cpuset-cpus "$CPU_LOAD" \
        --ulimit nofile=1048576:1048576 \
        -v "$OUT/ebin:/load:ro" -v "$REL_DIR/lib:/rel-lib:ro" "$EMQX_BUILDER" \
        bash -c "erl -noshell +S $load_cpus +P 4000000 -pa /load \$(printf -- '-pa %s ' /rel-lib/*/ebin) -run omp_load main $*" \
        >"$OUT/$name.result" 2>&1 || status=$?
    kill "$sampler"
    wait "$sampler" 2>/dev/null || true
    if ((status != 0)); then
        echo "== $name: load client failed with status $status" >&2
    fi
    all_metrics >"$OUT/$name.metrics.after"
    echo "stored_messages $(stored_messages)" >>"$OUT/$name.result"
    echo "== $name"
    cat "$OUT/$name.result"
    awk '{gsub("%", "", $2); v = $2 + 0; n[$1]++; s[$1] += v; if (v > m[$1]) m[$1] = v}
         END {for (c in n) printf "cpu %s avg %.0f%% max %.0f%%\n", c, s[c]/n[c], m[c]}' "$OUT/$name.stats"
}

down() {
    docker rm -f omp-load-client omp-load-emqx omp-load-emqx2 omp-load-emqx3 omp-load-db \
        >/dev/null 2>&1 || true
    docker network rm "$NET" >/dev/null 2>&1 || true
}

case "${1:-}" in
    up) shift; up "$@" ;;
    run) shift; run "$@" ;;
    down) down ;;
    *) echo "Usage: $0 up <backend> [jq filter] | run <name> [args] | down" >&2; exit 1 ;;
esac
