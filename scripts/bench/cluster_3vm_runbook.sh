#!/usr/bin/env bash
# Three-host cluster benchmark: two `trajectdb serve` shards with their SQL result caches off,
# one `trajectdb coordinator` with its result cache off, and the `multinode_cluster_bench`
# client on the coordinator host.
#
# Run one role per host, each in the foreground, in this order: shard0, shard1, coordinator,
# then client. `print` shows every command without running anything.
#
#   export SHARD0_ADDR=<shard0 private ip>:4401 SHARD1_ADDR=<shard1 private ip>:4402
#   export COORD_ADDR=<coordinator private ip>:4320
#   bash scripts/bench/cluster_3vm_runbook.sh print
#   DATA_DIR=<empty dir> bash scripts/bench/cluster_3vm_runbook.sh shard0       # host 1
#   DATA_DIR=<empty dir> bash scripts/bench/cluster_3vm_runbook.sh shard1       # host 2
#   bash scripts/bench/cluster_3vm_runbook.sh coordinator                       # host 3
#   OUT_DIR=<report dir> bash scripts/bench/cluster_3vm_runbook.sh client       # host 3
#
# The client writes report.json (its own argv and binary checksum, and every node's build and
# result-cache counters, with non-loopback hosts hidden) and beside it commands.txt (the command
# of every role) and host.txt (client host facts, source revision and binary checksums). After an
# uncached run, benchmarks/cluster/record_provenance.py writes result.json: the report with its
# provenance block (benchmarks/schema/bench_result_v2.json). Commit result.json, not report.json,
# as benchmarks/cluster/results/<YYYYMMDD>/<machine>.json. Run the client role from the clean
# checkout both binaries were built from; record_provenance.py exits 1, and the file fails the
# results schema, when the binaries were built from another commit or the run was not uncached.
# The shard hosts must run a copy of the same TRAJECTDB_BIN.
#
# Non-loopback binds without TLS and authentication are refused unless
# ALLOW_INSECURE_BIND=1 adds --allow-insecure-bind. Use that only on an isolated private
# network: the shards and the coordinator then accept unauthenticated plain-HTTP requests.
#
# Optional: TRAJECTDB_BIN, BENCH_BIN, TRACES (25000), CLIENTS (32), DURATION_SECS (30).
set -euo pipefail

TRAJECTDB_BIN="${TRAJECTDB_BIN:-./target/release/trajectdb}"
BENCH_BIN="${BENCH_BIN:-./target/release/examples/multinode_cluster_bench}"
TRACES="${TRACES:-25000}"
CLIENTS="${CLIENTS:-32}"
DURATION_SECS="${DURATION_SECS:-30}"

die() {
  echo "cluster_3vm_runbook: $*" >&2
  exit 2
}

require() {
  local name="$1"
  [[ -n "${!name:-}" ]] || die "set ${name}"
}

insecure_flag=()
if [[ "${ALLOW_INSECURE_BIND:-0}" == "1" ]]; then
  insecure_flag=(--allow-insecure-bind)
fi

shard_cmd() {
  local idx="$1" addr="$2" data="$3"
  cmd=("${TRAJECTDB_BIN}" serve --data "${data}" --node-id "shard-${idx}" --bind "${addr}"
    --disable-query-cache ${insecure_flag[@]+"${insecure_flag[@]}"})
}

coordinator_cmd() {
  cmd=("${TRAJECTDB_BIN}" coordinator --bind "${COORD_ADDR}"
    --shards "0=http://${SHARD0_ADDR},1=http://${SHARD1_ADDR}" --no-coord-query-cache
    ${insecure_flag[@]+"${insecure_flag[@]}"})
}

client_cmd() {
  local out="$1"
  cmd=("${BENCH_BIN}" --coord "${COORD_ADDR}" --traces "${TRACES}" --clients "${CLIENTS}"
    --duration-secs "${DURATION_SECS}" --unique-nonce --require-uncached
    --out-json "${out}/report.json")
}

quoted() {
  local out="" part
  for part in "$@"; do
    out+="$(printf '%q' "${part}") "
  done
  printf '%s\n' "${out% }"
}

print_all() {
  local out="${OUT_DIR:-bench-out}"
  local data="${DATA_DIR:-/path/to/empty/shard/dir}"
  echo "# host 1: shard0 (empty data directory)"
  shard_cmd 0 "${SHARD0_ADDR}" "${data}"
  quoted "${cmd[@]}"
  echo "# host 2: shard1 (empty data directory)"
  shard_cmd 1 "${SHARD1_ADDR}" "${data}"
  quoted "${cmd[@]}"
  echo "# host 3: coordinator"
  coordinator_cmd
  quoted "${cmd[@]}"
  echo "# host 3: client, once GET /health returns 200 on all three"
  client_cmd "${out}"
  quoted "${cmd[@]}"
}

role="${1:-print}"
require SHARD0_ADDR
require SHARD1_ADDR
require COORD_ADDR

case "${role}" in
  print)
    print_all
    ;;
  shard0 | shard1)
    require DATA_DIR
    if [[ -d "${DATA_DIR}" ]] && [[ -n "$(ls -A "${DATA_DIR}")" ]]; then
      die "DATA_DIR ${DATA_DIR} is not empty; the client needs empty shards"
    fi
    mkdir -p "${DATA_DIR}"
    if [[ "${role}" == "shard0" ]]; then
      shard_cmd 0 "${SHARD0_ADDR}" "${DATA_DIR}"
    else
      shard_cmd 1 "${SHARD1_ADDR}" "${DATA_DIR}"
    fi
    exec "${cmd[@]}"
    ;;
  coordinator)
    coordinator_cmd
    exec "${cmd[@]}"
    ;;
  client)
    require OUT_DIR
    mkdir -p "${OUT_DIR}"
    print_all >"${OUT_DIR}/commands.txt"
    {
      echo "uname: $(uname -srm)"
      echo "nproc: $(nproc 2>/dev/null || echo unknown)"
      if [[ -r /proc/cpuinfo ]]; then
        echo "cpu: $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | sed 's/^ *//')"
      fi
      if [[ -r /proc/meminfo ]]; then
        echo "mem: $(grep -m1 MemTotal /proc/meminfo | sed 's/  */ /g')"
      fi
      if command -v git >/dev/null 2>&1 && git rev-parse HEAD >/dev/null 2>&1; then
        echo "source_revision: $(git rev-parse HEAD)"
      fi
      if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "${TRAJECTDB_BIN}" "${BENCH_BIN}"
      fi
    } >"${OUT_DIR}/host.txt"
    client_cmd "${OUT_DIR}"
    "${cmd[@]}"
    # The result file. The coordinator and shard command lines are this runbook's commands for
    # those roles, as in commands.txt: the client cannot read the command line of a process on
    # another host.
    shard_cmd 0 "${SHARD0_ADDR}" "${DATA_DIR:-/path/to/empty/shard/dir}"
    shard0_line="$(quoted "${cmd[@]}")"
    shard_cmd 1 "${SHARD1_ADDR}" "${DATA_DIR:-/path/to/empty/shard/dir}"
    shard1_line="$(quoted "${cmd[@]}")"
    coordinator_cmd
    coordinator_line="$(quoted "${cmd[@]}")"
    python3 benchmarks/cluster/record_provenance.py --report "${OUT_DIR}/report.json" \
      --server-binary "${TRAJECTDB_BIN}" \
      --process "shard0=${shard0_line}" --process "shard1=${shard1_line}" \
      --process "coordinator=${coordinator_line}" \
      --dataset "commands_txt=${OUT_DIR}/commands.txt" \
      --out-json "${OUT_DIR}/result.json"
    ;;
  *)
    die "unknown role '${role}' (print, shard0, shard1, coordinator, client)"
    ;;
esac
