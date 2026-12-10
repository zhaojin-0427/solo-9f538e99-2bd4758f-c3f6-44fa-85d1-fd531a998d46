#!/usr/bin/env bash
#
# Run the FULL hot-segment cutover stack natively (same Python code that the
# Docker Compose deployment runs) and execute the acceptance scenario.
#
# Usage:
#   scripts/run_local.sh [OUTPUT_DIR]
#
# OUTPUT_DIR defaults to a private mktemp directory (/tmp/solo-check.XXXXXXXX)
# holding runtime DBs, queue WALs and logs.  On success logs/evidence are
# copied into /workspace/results/runs/<RUN_ID>/ and the temp dir is removed
# (set KEEP_TMP=1 to retain it).  On failure the temp dir is retained and its
# path printed.
#
# Tunables: API_PORT MQ_OLD_PORT MQ_NEW_PORT SEALER_OLD_PORT SEALER_NEW_PORT
#           QUICK=1 (shorter timing) SCENARIO_EXTRA="..." KEEP_TMP=1
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

OUTPUT_DIR="${1:-${OUTPUT_DIR:-}}"
if [[ -z "${OUTPUT_DIR}" ]]; then
  OUTPUT_DIR="$(mktemp -d /tmp/solo-check.XXXXXXXX)"
fi
mkdir -p "${OUTPUT_DIR}/data/mq-old" "${OUTPUT_DIR}/data/mq-new" \
         "${OUTPUT_DIR}/logs" "${OUTPUT_DIR}/pids"
RUN_ID="${RUN_ID:-local-$(date +%Y%m%d-%H%M%S)-$$}"
EVIDENCE_DIR="${REPO_ROOT}/results/runs/${RUN_ID}"
mkdir -p "${EVIDENCE_DIR}"

API_PORT="${API_PORT:-18080}"
MQ_OLD_PORT="${MQ_OLD_PORT:-19101}"
MQ_NEW_PORT="${MQ_NEW_PORT:-19102}"
SEALER_OLD_PORT="${SEALER_OLD_PORT:-19111}"
SEALER_NEW_PORT="${SEALER_NEW_PORT:-19112}"
SEALER_WORKERS="${SEALER_WORKERS:-4}"

export PYTHONPATH="${REPO_ROOT}${PYTHONPATH:+:${PYTHONPATH}}"
PYTHON="${PYTHON:-python3}"

PIDS=()
cleanup() {
  local rc=$?
  echo "[run_local] cleaning up processes (rc=${rc})"
  for pid in "${PIDS[@]:-}"; do
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      kill -TERM "${pid}" 2>/dev/null || true
    fi
  done
  sleep 1
  for pid in "${PIDS[@]:-}"; do
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      kill -KILL "${pid}" 2>/dev/null || true
    fi
  done
  # Preserve logs as evidence regardless of outcome.
  if [[ -d "${OUTPUT_DIR}/logs" ]]; then
    cp -a "${OUTPUT_DIR}/logs/." "${EVIDENCE_DIR}/logs/" 2>/dev/null || true
  fi
  cp -a "${OUTPUT_DIR}" "${EVIDENCE_DIR}/runtime-snapshot" 2>/dev/null || true
  if [[ ${rc} -eq 0 && "${KEEP_TMP:-0}" != "1" ]]; then
    rm -rf "${OUTPUT_DIR}"
    echo "[run_local] temp dir removed: ${OUTPUT_DIR}"
  else
    echo "[run_local] temp dir retained for inspection: ${OUTPUT_DIR}"
  fi
  echo "[run_local] evidence: ${EVIDENCE_DIR}"
  exit "${rc}"
}
trap cleanup EXIT INT TERM

start_proc() {
  local name="$1"; shift
  echo "[run_local] starting ${name}: $*"
  nohup "$@" >"${OUTPUT_DIR}/logs/${name}.log" 2>&1 &
  local pid=$!
  PIDS+=("${pid}")
  echo "${pid}" >"${OUTPUT_DIR}/pids/${name}.pid"
}

wait_tcp() {
  local host="$1" port="$2" timeout_s="${3:-30}"
  local deadline=$((SECONDS + timeout_s))
  while (( SECONDS < deadline )); do
    if (exec 3<>"/dev/tcp/${host}/${port}") 2>/dev/null; then
      exec 3>&- 3<&- 2>/dev/null || true
      return 0
    fi
    sleep 0.2
  done
  echo "[run_local] ERROR: tcp ${host}:${port} not ready after ${timeout_s}s" >&2
  return 1
}

wait_http() {
  local url="$1" timeout_s="${2:-40}"
  local deadline=$((SECONDS + timeout_s))
  while (( SECONDS < deadline )); do
    if "${PYTHON}" -c "import urllib.request,sys; urllib.request.urlopen('${url}', timeout=2).read()" 2>/dev/null; then
      return 0
    fi
    # Fail fast if the API process died.
    if ! kill -0 "$(cat "${OUTPUT_DIR}/pids/api.pid" 2>/dev/null || echo 0)" 2>/dev/null; then
      echo "[run_local] ERROR: api process exited; tail of api.log:" >&2
      tail -50 "${OUTPUT_DIR}/logs/api.log" >&2 || true
      return 1
    fi
    sleep 0.3
  done
  echo "[run_local] ERROR: ${url} not ready" >&2
  tail -50 "${OUTPUT_DIR}/logs/api.log" >&2 || true
  return 1
}

# 1) Two independent queue brokers.
start_proc mq-old "${PYTHON}" -m hotseg.mq_broker \
  --name old --host 127.0.0.1 --port "${MQ_OLD_PORT}" \
  --data-dir "${OUTPUT_DIR}/data/mq-old"
start_proc mq-new "${PYTHON}" -m hotseg.mq_broker \
  --name new --host 127.0.0.1 --port "${MQ_NEW_PORT}" \
  --data-dir "${OUTPUT_DIR}/data/mq-new"
wait_tcp 127.0.0.1 "${MQ_OLD_PORT}"
wait_tcp 127.0.0.1 "${MQ_NEW_PORT}"

# 2) Two independent sealing workers.
start_proc sealer-old "${PYTHON}" -m hotseg.sealer \
  --side old --db-path "${OUTPUT_DIR}/data/old.db" \
  --mq-host 127.0.0.1 --mq-port "${MQ_OLD_PORT}" \
  --admin-host 127.0.0.1 --admin-port "${SEALER_OLD_PORT}" \
  --workers "${SEALER_WORKERS}"
start_proc sealer-new "${PYTHON}" -m hotseg.sealer \
  --side new --db-path "${OUTPUT_DIR}/data/new.db" \
  --mq-host 127.0.0.1 --mq-port "${MQ_NEW_PORT}" \
  --admin-host 127.0.0.1 --admin-port "${SEALER_NEW_PORT}" \
  --workers "${SEALER_WORKERS}"

# 3) The single directory API (PID stays constant across switches).
export HOTSEG_OLD_DB="${OUTPUT_DIR}/data/old.db"
export HOTSEG_NEW_DB="${OUTPUT_DIR}/data/new.db"
export HOTSEG_OLD_MQ="127.0.0.1:${MQ_OLD_PORT}"
export HOTSEG_NEW_MQ="127.0.0.1:${MQ_NEW_PORT}"
export HOTSEG_SEALER_OLD_URL="http://127.0.0.1:${SEALER_OLD_PORT}"
export HOTSEG_SEALER_NEW_URL="http://127.0.0.1:${SEALER_NEW_PORT}"
start_proc api "${PYTHON}" -m hotseg.api_server \
  --host 127.0.0.1 --port "${API_PORT}"
wait_http "http://127.0.0.1:${API_PORT}/healthz"

echo "[run_local] stack ready; running scenario run_id=${RUN_ID}"
SCENARIO_ARGS=(--base-url "http://127.0.0.1:${API_PORT}"
               --report-dir "${REPO_ROOT}/results"
               --runtime-dir "${OUTPUT_DIR}"
               --run-id "${RUN_ID}")
if [[ "${QUICK:-0}" == "1" ]]; then
  SCENARIO_ARGS+=(--quick)
fi
# shellcheck disable=SC2206
if [[ -n "${SCENARIO_EXTRA:-}" ]]; then
  SCENARIO_ARGS+=(${SCENARIO_EXTRA})
fi

set +e
"${PYTHON}" -m hotseg.scenario "${SCENARIO_ARGS[@]}" 2>&1 | tee "${OUTPUT_DIR}/logs/scenario.log"
RC=${PIPESTATUS[0]}
set -e

cp -a "${REPO_ROOT}/results/scenario-report-${RUN_ID}.json" "${EVIDENCE_DIR}/" 2>/dev/null || true
cp -a "${REPO_ROOT}/results/VERIFICATION-${RUN_ID}.md" "${EVIDENCE_DIR}/" 2>/dev/null || true
cp -a "${REPO_ROOT}/results/loadgen-report-${RUN_ID}.json" "${EVIDENCE_DIR}/" 2>/dev/null || true
cp -a "${REPO_ROOT}/results/load-status-${RUN_ID}.json" "${EVIDENCE_DIR}/" 2>/dev/null || true

echo "[run_local] scenario exit=${RC}; report: ${REPO_ROOT}/results/VERIFICATION-${RUN_ID}.md"
exit "${RC}"
