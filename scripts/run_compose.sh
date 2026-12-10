#!/usr/bin/env bash
#
# Start the hot-segment cutover stack with Docker Compose and run the full
# acceptance scenario against the containerized API.
#
# Usage: scripts/run_compose.sh [--quick] [--keep]
#   --quick   shortened timing (smoke run)
#   --keep    leave the stack and volumes running after the scenario
#
# Reports are written to /workspace/results (bind-mounted into the scenario
# container).  Compose logs are archived under results/runs/<RUN_ID>/.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${REPO_ROOT}"

QUICK=0
KEEP=0
for arg in "$@"; do
  case "${arg}" in
    --quick) QUICK=1 ;;
    --keep) KEEP=1 ;;
    *) echo "unknown argument: ${arg}" >&2; exit 2 ;;
  esac
done

RUN_ID="compose-$(date +%Y%m%d-%H%M%S)-$$"
EVIDENCE_DIR="${REPO_ROOT}/results/runs/${RUN_ID}"
mkdir -p "${EVIDENCE_DIR}"

COMPOSE="docker compose"
if ! command -v docker >/dev/null 2>&1; then
  echo "docker CLI not found; install Docker Engine with Compose plugin." >&2
  exit 127
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "'docker compose' plugin unavailable." >&2
  exit 127
fi

echo "[run_compose] building and starting stack (run_id=${RUN_ID})"
${COMPOSE} up -d --build

echo "[run_compose] waiting for API health"
for i in $(seq 1 90); do
  if python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:18080/healthz', timeout=3).read()" 2>/dev/null; then
    echo "[run_compose] API healthy"
    break
  fi
  sleep 1
  if (( i == 90 )); then
    echo "[run_compose] API did not become healthy; recent logs:" >&2
    ${COMPOSE} logs --no-color api >"${EVIDENCE_DIR}/api.log" 2>&1 || true
    tail -80 "${EVIDENCE_DIR}/api.log" >&2 || true
    exit 1
  fi
done

SCENARIO_ARGS=(run --rm scenario
  python -m hotseg.scenario --base-url http://api:8080
  --report-dir /reports --run-id "${RUN_ID}")
if [[ "${QUICK}" == "1" ]]; then
  SCENARIO_ARGS+=(--quick)
fi

set +e
${COMPOSE} "${SCENARIO_ARGS[@]}" 2>&1 | tee "${EVIDENCE_DIR}/scenario.log"
RC=${PIPESTATUS[0]}
set -e

${COMPOSE} logs --no-color >"${EVIDENCE_DIR}/compose-all.log" 2>&1 || true
cp -a "${REPO_ROOT}/results/scenario-report-${RUN_ID}.json" "${EVIDENCE_DIR}/" 2>/dev/null || true
cp -a "${REPO_ROOT}/results/VERIFICATION-${RUN_ID}.md" "${EVIDENCE_DIR}/" 2>/dev/null || true

if [[ "${KEEP}" == "1" ]]; then
  echo "[run_compose] stack left running: ${COMPOSE} ps; to tear down: ${COMPOSE} down -v"
else
  echo "[run_compose] tearing down stack and volumes"
  ${COMPOSE} down -v --remove-orphans || true
fi

echo "[run_compose] scenario exit=${RC}; report: ${REPO_ROOT}/results/VERIFICATION-${RUN_ID}.md"
exit "${RC}"
