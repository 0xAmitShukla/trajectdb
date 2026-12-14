#!/usr/bin/env bash
# Unattended 24–72 Hour Staging GCP Chaos Soak Launcher (Isolated + Hard Cost Cap)
#
# Launches a strictly isolated ARM64 GCP VM in the caller-specified non-production GCP project
# with NO service account, NO OAuth scopes, NO external IP (IAP SSH/SCP only), and a hard
# GCP `--max-run-duration` + `--instance-termination-action=DELETE` cost-safety deadline.
#
# Usage:
#   ./scripts/run_72h_soak_gcp.sh --project my-staging-project --subnet my-staging-subnet --zone us-central1-a --hours 24
#   TRAJECTDB_SOAK_PROJECT=my-staging-project TRAJECTDB_SOAK_SUBNET=my-staging-subnet \
#     ./scripts/run_72h_soak_gcp.sh --zone us-central1-a --hours 72 --clients 32
set -euo pipefail

PROJECT="${TRAJECTDB_SOAK_PROJECT:-}"
ZONE="${TRAJECTDB_SOAK_ZONE:-us-central1-a}"
SUBNET="${TRAJECTDB_SOAK_SUBNET:-}"
TAGS="${TRAJECTDB_SOAK_TAGS:-trajectdb-soak}"
MACHINE="${TRAJECTDB_SOAK_MACHINE:-c4a-standard-8}"
HOURS=24
KILL_INTERVAL=600
CLIENTS=32
VM="tdb-soak-${HOURS}h-$(date +%m%d%H%M)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --project) PROJECT="$2"; shift 2 ;;
    --zone) ZONE="$2"; shift 2 ;;
    --subnet) SUBNET="$2"; shift 2 ;;
    --tags) TAGS="$2"; shift 2 ;;
    --machine) MACHINE="$2"; shift 2 ;;
    --hours) HOURS="$2"; shift 2 ;;
    --kill-interval-secs) KILL_INTERVAL="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    -h|--help)
      echo "Usage: $0 --project <gcp-staging-project> [--zone us-central1-a] [--subnet <vpc-subnet>] [--tags <net-tags>] [--hours 24|72] [--clients 32]"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

# Hard safety guardrail: test/soak VMs MUST specify an explicit project and never inherit gcloud defaults or target prod.
if [[ -z "$PROJECT" ]]; then
  echo "ERROR: --project <gcp-project> (or TRAJECTDB_SOAK_PROJECT) is required so gcloud defaults are never inherited." >&2
  exit 1
fi
if [[ "$PROJECT" == *prod* ]]; then
  echo "ERROR: Refusing to launch soak VM in production-named project '${PROJECT}'." >&2
  exit 1
fi

MAX_RUN_SECS=$(( HOURS * 3600 + 1800 )) # +30m build/collection buffer, then hard GCP auto-deletion.
SUBNET_ARGS=()
if [[ -n "$SUBNET" ]]; then
  SUBNET_ARGS=(--subnet="$SUBNET")
fi
TAG_ARGS=()
if [[ -n "$TAGS" ]]; then
  TAG_ARGS=(--tags="$TAGS")
fi

echo "==> Launching isolated ${HOURS}h TrajectDB Chaos Soak on ${VM} (${MACHINE}, ${ZONE}, subnet=${SUBNET:-default}, tags=${TAGS:-none}, project=${PROJECT})"
echo "    Hard auto-termination: ${MAX_RUN_SECS}s | Kill interval: ${KILL_INTERVAL}s | Clients: ${CLIENTS}"
echo "    Isolation: --no-service-account --no-scopes --no-address (IAP tcp:22 only)"

gcloud compute instances create "$VM" \
  --project "$PROJECT" --no-service-account --no-scopes --no-address \
  --zone="$ZONE" \
  "${SUBNET_ARGS[@]}" \
  "${TAG_ARGS[@]}" \
  --machine-type="$MACHINE" \
  --image-family=ubuntu-2404-lts-arm64 \
  --image-project=ubuntu-os-cloud \
  --boot-disk-size=500GB \
  --boot-disk-type=hyperdisk-balanced \
  --boot-disk-auto-delete \
  --maintenance-policy=TERMINATE \
  --max-run-duration="${MAX_RUN_SECS}s" \
  --instance-termination-action=DELETE \
  --metadata="soak-hours=${HOURS},kill-interval=${KILL_INTERVAL},clients=${CLIENTS}"

echo "==> VM ${VM} provisioned in ${PROJECT} with hard GCP DELETE deadline (${MAX_RUN_SECS}s)."
echo "==> Upload repo, run soak, and retrieve JSONL telemetry strictly via IAP:"
echo "    gcloud compute ssh ${VM} --project ${PROJECT} --zone=${ZONE} --tunnel-through-iap"
echo "    # On VM: cargo build --locked --release --example chaos_soak_72h"
echo "    #        nohup ./target/release/examples/chaos_soak_72h --data-dir /data/soak --duration-hours ${HOURS} --kill-interval-secs ${KILL_INTERVAL} --clients ${CLIENTS} --telemetry-jsonl /data/soak.jsonl >/data/soak.log 2>&1 &"
echo "    # Fetch: gcloud compute scp ${VM}:/data/soak.jsonl ./soak.jsonl --project ${PROJECT} --zone=${ZONE} --tunnel-through-iap"
