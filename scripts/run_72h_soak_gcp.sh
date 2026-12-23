#!/usr/bin/env bash
# Unattended 24–72 Hour Staging GCP Chaos Soak Launcher (Hard Cost Cap)
#
# Launches an ARM64 GCP VM in the caller-specified GCP project, subnet and network tags with NO
# service account, NO OAuth scopes, NO external IP, and a hard GCP `--max-run-duration` +
# `--instance-termination-action=DELETE` cost-safety deadline.
#
# What this script checks before it creates the VM, and what it does not:
# - --project, --subnet and --tags (or TRAJECTDB_SOAK_PROJECT, TRAJECTDB_SOAK_SUBNET and
#   TRAJECTDB_SOAK_TAGS) are required and have no defaults; an empty value is refused before any
#   gcloud call. The gcloud default project is never inherited, the create never falls back to
#   the project's default network or a built-in tag, and no project or network name lives in
#   this repository.
# - The project must be on the operator allowlist and must carry the staging label. Both come
#   from outside the repository: the environment variables below, or the file
#   ${XDG_CONFIG_HOME:-$HOME/.config}/trajectdb/soak.env (KEY=VALUE lines; the environment wins):
#     TRAJECTDB_SOAK_ALLOWED_PROJECTS  comma- or space-separated project IDs
#     TRAJECTDB_SOAK_REQUIRED_LABEL    key=value; `gcloud projects describe` must report it
#     TRAJECTDB_SOAK_ALLOWED_REGIONS   comma- or space-separated regions
#   A project whose name contains "prod" is refused even when it is on the allowlist. That name
#   test is only an extra layer: a production project whose ID does not contain "prod" passes
#   it, so the allowlist and the label are the checks that decide which project is accepted.
# - The zone's region must be on the allowed-region list, and the subnet must exist in that
#   region in the same project (`gcloud compute networks subnets describe`).
# - On the subnet's VPC network, `gcloud compute firewall-rules list` must show an enabled
#   INGRESS rule that targets one of the --tags and denies all protocols from 0.0.0.0/0. No
#   enabled INGRESS allow rule that applies to the VM (no target tags, or a shared tag) may have
#   a lower priority number than that deny rule. The one exception is an allow whose only
#   source is the IAP range 35.235.240.0/20 on tcp:22, which the printed ssh/scp commands need.
# - Not checked: hierarchical and network firewall policies (the firewall-rules list does not
#   show them) and IPv6 sources. The IAM controls on the project are the primary isolation;
#   these checks are a second layer.
# - With no external IP, the printed ssh/scp commands reach the VM through an IAP tunnel. The
#   script creates no firewall rule: pass the tag of an existing deny-all ingress rule.
#
# Usage:
#   ./scripts/run_72h_soak_gcp.sh --project my-staging-project --subnet my-staging-subnet \
#     --tags my-deny-all-tag --zone us-central1-a --hours 24
#   TRAJECTDB_SOAK_PROJECT=my-staging-project TRAJECTDB_SOAK_SUBNET=my-staging-subnet \
#     TRAJECTDB_SOAK_TAGS=my-deny-all-tag \
#     ./scripts/run_72h_soak_gcp.sh --zone us-central1-a --hours 72 --clients 32
set -euo pipefail

PROJECT="${TRAJECTDB_SOAK_PROJECT:-}"
ZONE="${TRAJECTDB_SOAK_ZONE:-us-central1-a}"
SUBNET="${TRAJECTDB_SOAK_SUBNET:-}"
TAGS="${TRAJECTDB_SOAK_TAGS:-}"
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
      echo "Usage: $0 --project <gcp-staging-project> --subnet <vpc-subnet> --tags <deny-all-ingress-tags> [--zone us-central1-a] [--machine c4a-standard-8] [--hours 24|72] [--kill-interval-secs 600] [--clients 32]"
      exit 0
      ;;
    *) echo "Unknown arg: $1" >&2; exit 1 ;;
  esac
done

refuse() {
  echo "ERROR: $*" >&2
  exit 1
}

# Guardrail: require an explicit project so the gcloud default project is never inherited.
if [[ -z "$PROJECT" ]]; then
  refuse "--project <gcp-project> (or TRAJECTDB_SOAK_PROJECT) is required so gcloud defaults are never inherited."
fi
if [[ "$PROJECT" == *prod* ]]; then
  refuse "Refusing to launch soak VM in production-named project '${PROJECT}'."
fi
# Guardrail: require an explicit subnet and network tags, so the VM never lands in the project's
# default network and never relies on a built-in tag name. Nothing below reassigns either value.
if [[ -z "$SUBNET" ]]; then
  refuse "--subnet <vpc-subnet> (or TRAJECTDB_SOAK_SUBNET) is required; there is no default network."
fi
if [[ -z "$TAGS" ]]; then
  refuse "--tags <net-tags> (or TRAJECTDB_SOAK_TAGS) is required; the tag must be the target of a deny-all ingress rule."
fi
# Regular expressions live in variables so bash 3.2 (macOS) and later parse them the same way.
TAGS_RE='^[a-z0-9-]+(,[a-z0-9-]+)*$'
ZONE_RE='^[a-z]+-[a-z]+[0-9]+-[a-z]$'
LABEL_KEY_RE='^[a-z][a-z0-9_-]*$'
if [[ ! "$TAGS" =~ $TAGS_RE ]]; then
  refuse "--tags must be a comma-separated list of lowercase network tags, got '${TAGS}'."
fi
if [[ ! "$ZONE" =~ $ZONE_RE ]]; then
  refuse "--zone must be a GCP zone such as us-central1-a, got '${ZONE}'."
fi
REGION="${ZONE%-*}"

SOAK_CONFIG_FILE="${XDG_CONFIG_HOME:-${HOME:-}/.config}/trajectdb/soak.env"

# Prints the value of KEY from the operator config file, if present. The file is parsed as
# KEY=VALUE lines and never executed.
config_value() {
  local key="$1" line k v
  [[ -f "$SOAK_CONFIG_FILE" ]] || return 0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line="${line#"${line%%[![:space:]]*}"}"
    case "$line" in
      ''|'#'*) continue ;;
    esac
    line="${line#export }"
    k="${line%%=*}"
    [[ "$k" == "$key" ]] || continue
    v="${line#*=}"
    v="${v%\"}"
    v="${v#\"}"
    v="${v%\'}"
    v="${v#\'}"
    printf '%s' "$v"
    return 0
  done < "$SOAK_CONFIG_FILE"
  return 0
}

# Succeeds when WANT is one of the comma- or space-separated items in LIST.
list_contains() {
  local list="$1" want="$2" item found=1
  local IFS=', '
  set -f
  for item in $list; do
    if [[ "$item" == "$want" ]]; then
      found=0
      break
    fi
  done
  set +f
  return "$found"
}

ALLOWED_PROJECTS="${TRAJECTDB_SOAK_ALLOWED_PROJECTS:-$(config_value TRAJECTDB_SOAK_ALLOWED_PROJECTS)}"
REQUIRED_LABEL="${TRAJECTDB_SOAK_REQUIRED_LABEL:-$(config_value TRAJECTDB_SOAK_REQUIRED_LABEL)}"
ALLOWED_REGIONS="${TRAJECTDB_SOAK_ALLOWED_REGIONS:-$(config_value TRAJECTDB_SOAK_ALLOWED_REGIONS)}"

if [[ -z "$ALLOWED_PROJECTS" || -z "$REQUIRED_LABEL" || -z "$ALLOWED_REGIONS" ]]; then
  refuse "TRAJECTDB_SOAK_ALLOWED_PROJECTS, TRAJECTDB_SOAK_REQUIRED_LABEL and TRAJECTDB_SOAK_ALLOWED_REGIONS must all be set, in the environment or in ${SOAK_CONFIG_FILE}."
fi
if ! list_contains "$ALLOWED_PROJECTS" "$PROJECT"; then
  refuse "Project '${PROJECT}' is not on the soak project allowlist."
fi
if ! list_contains "$ALLOWED_REGIONS" "$REGION"; then
  refuse "Region '${REGION}' (zone ${ZONE}) is not on the soak region allowlist."
fi

LABEL_KEY="${REQUIRED_LABEL%%=*}"
LABEL_VALUE="${REQUIRED_LABEL#*=}"
if [[ "$REQUIRED_LABEL" != *=* || ! "$LABEL_KEY" =~ $LABEL_KEY_RE || -z "$LABEL_VALUE" ]]; then
  refuse "TRAJECTDB_SOAK_REQUIRED_LABEL must be key=value with a lowercase label key."
fi
if ! ACTUAL_LABEL="$(gcloud projects describe "$PROJECT" --format="value(labels.${LABEL_KEY})")"; then
  refuse "Could not read the labels of project '${PROJECT}'."
fi
if [[ "$ACTUAL_LABEL" != "$LABEL_VALUE" ]]; then
  refuse "Project '${PROJECT}' does not carry the required staging label '${LABEL_KEY}'."
fi

if ! NETWORK="$(gcloud compute networks subnets describe "$SUBNET" --project "$PROJECT" --region "$REGION" --format="value(network)")" || [[ -z "$NETWORK" ]]; then
  refuse "Subnet '${SUBNET}' was not found in region ${REGION} of project '${PROJECT}'."
fi

# Reads the firewall rules (Compute API JSON) and checks the deny-all rule and its priority.
FIREWALL_CHECK_PY=""
IFS= read -r -d '' FIREWALL_CHECK_PY <<'PY' || true
import json
import sys

path, network, tags_csv = sys.argv[1:4]
tags = {t for t in tags_csv.split(",") if t}
IAP_SOURCE = ["35.235.240.0/20"]


def network_key(url):
    idx = url.find("projects/")
    return url[idx:] if idx >= 0 else url


def priority(rule):
    return int(rule.get("priority", 1000))


def applies_to_vm(rule):
    # The VM has no service account, so service-account-targeted rules never apply to it.
    if rule.get("targetServiceAccounts"):
        return False
    targets = set(rule.get("targetTags") or [])
    return not targets or bool(targets & tags)


def is_iap_ssh_only(rule):
    if rule.get("sourceTags") or rule.get("sourceServiceAccounts"):
        return False
    if sorted(rule.get("sourceRanges") or []) != IAP_SOURCE:
        return False
    allowed = rule.get("allowed") or []
    return (
        len(allowed) == 1
        and allowed[0].get("IPProtocol") == "tcp"
        and (allowed[0].get("ports") or []) == ["22"]
    )


with open(path, encoding="utf-8") as handle:
    rules = json.load(handle)

want = network_key(network)
ingress = [
    rule
    for rule in rules
    if network_key(rule.get("network", "")) == want
    and rule.get("direction", "INGRESS") == "INGRESS"
    and not rule.get("disabled", False)
]
denies = [
    rule
    for rule in ingress
    if set(rule.get("targetTags") or []) & tags
    and "0.0.0.0/0" in (rule.get("sourceRanges") or [])
    and any(d.get("IPProtocol") == "all" for d in (rule.get("denied") or []))
]
if not denies:
    print("no enabled INGRESS rule on the subnet's network denies all protocols from 0.0.0.0/0 for the tags")
    sys.exit(1)
deny_priority = min(priority(rule) for rule in denies)
outranking = sorted(
    rule.get("name", "?")
    for rule in ingress
    if rule.get("allowed")
    and applies_to_vm(rule)
    and not is_iap_ssh_only(rule)
    and priority(rule) < deny_priority
)
if outranking:
    print(
        "these INGRESS allow rules apply to the VM and outrank the deny-all rule (priority %d): %s"
        % (deny_priority, ", ".join(outranking))
    )
    sys.exit(1)
print("deny-all ingress rule at priority %d covers the tags" % deny_priority)
PY

FIREWALL_JSON="$(mktemp)"
trap 'rm -f "$FIREWALL_JSON"' EXIT
if ! gcloud compute firewall-rules list --project "$PROJECT" --format=json > "$FIREWALL_JSON"; then
  refuse "Could not list the firewall rules of project '${PROJECT}'."
fi
if ! FIREWALL_RESULT="$(python3 -c "$FIREWALL_CHECK_PY" "$FIREWALL_JSON" "$NETWORK" "$TAGS")"; then
  refuse "Firewall check failed for tags '${TAGS}': ${FIREWALL_RESULT:-the check could not run}"
fi

MAX_RUN_SECS=$(( HOURS * 3600 + 1800 )) # +30m build/collection buffer, then hard GCP auto-deletion.

echo "==> Launching ${HOURS}h TrajectDB Chaos Soak on ${VM} (${MACHINE}, ${ZONE}, subnet=${SUBNET}, tags=${TAGS}, project=${PROJECT})"
echo "    Hard auto-termination: ${MAX_RUN_SECS}s | Kill interval: ${KILL_INTERVAL}s | Clients: ${CLIENTS}"
echo "    Isolation: --no-service-account --no-scopes --no-address (no external IP); project allowlisted and labelled; ${FIREWALL_RESULT}"

gcloud compute instances create "$VM" \
  --project "$PROJECT" --no-service-account --no-scopes --no-address \
  --zone="$ZONE" \
  --subnet="$SUBNET" \
  --tags="$TAGS" \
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
echo "==> Upload repo, run soak, and retrieve JSONL telemetry through an IAP tunnel:"
echo "    gcloud compute ssh ${VM} --project ${PROJECT} --zone=${ZONE} --tunnel-through-iap"
echo "    # On VM: cargo build --locked --release --example chaos_soak_72h"
echo "    #        nohup ./target/release/examples/chaos_soak_72h --data-dir /data/soak --duration-hours ${HOURS} --kill-interval-secs ${KILL_INTERVAL} --clients ${CLIENTS} --telemetry-jsonl /data/soak.jsonl >/data/soak.log 2>&1 &"
echo "    # Fetch: gcloud compute scp ${VM}:/data/soak.jsonl ./soak.jsonl --project ${PROJECT} --zone=${ZONE} --tunnel-through-iap"
