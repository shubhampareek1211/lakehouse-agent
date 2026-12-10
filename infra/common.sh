# shellcheck shell=bash disable=SC2034  # variables here are used by the scripts that source this file
# Shared settings and helpers for infra/*.sh. Sourced, never executed.
#
# Why a shared file: deploy.sh, secrets.sh, cd.sh and smoke.sh must agree on names (service, service accounts,
# secret ids) and on which .env keys are secret. Every gcloud call passes --project explicitly, because the
# local gcloud default project is not the deploy project.
#
# Secrets: values are read from .env by python-dotenv (the same parser the app uses) and only ever go to a pipe
# (`gcloud secrets versions add --data-file=-`) or a curl header read from stdin. They are never echoed, logged,
# passed as command-line arguments, or written to disk.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$REPO_ROOT/.env}"
DRY_RUN="${DRY_RUN:-0}"

# ---------------------------------------------------------------------------------------------- names
PROJECT_ID="${PROJECT_ID:-phonic-weaver-475017-n1}"   # deploy project (chosen 12/6; same as GOOGLE_CLOUD_PROJECT for Vertex)
REGION="${REGION:-us-west1}"              # near the Databricks workspace (AWS us-west-2, Oregon, since 12/10); Vertex uses "global"
SERVICE="${SERVICE:-lakehouse-agent}"
AR_REPO="${AR_REPO:-lakehouse-agent}"      # Artifact Registry docker repository
IMAGE="${REGION}-docker.pkg.dev/${PROJECT_ID}/${AR_REPO}/${SERVICE}"
RUNTIME_SA_NAME="${RUNTIME_SA_NAME:-lakehouse-agent-run}"
BUILD_SA_NAME="${BUILD_SA_NAME:-lakehouse-agent-build}"
RUNTIME_SA="${RUNTIME_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
BUILD_SA="${BUILD_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
GITHUB_REPO="${GITHUB_REPO:-shubhampareek1211/lakehouse-agent}"
CB_CONNECTION="${CB_CONNECTION:-lakehouse-agent-gh}"
CB_REPO_NAME="${CB_REPO_NAME:-lakehouse-agent}"
TRIGGER_NAME="${TRIGGER_NAME:-lakehouse-agent-main}"
SECRET_PREFIX="${SECRET_PREFIX:-lakehouse}"

# ---------------------------------------------------------------------------------------------- .env keys
# Every key in .env.example must be in exactly one list (check_env_example warns otherwise).
SECRET_KEYS=(DATABRICKS_CLIENT_SECRET PROMOTER_CLIENT_SECRET MCP_TOKEN)   # no passcodes since 12/8
REQUIRED_SECRET_KEYS=(DATABRICKS_CLIENT_SECRET MCP_TOKEN)   # others: feature off when absent
PLAIN_KEYS=(DATABRICKS_HOST SQL_WAREHOUSE_ID CATALOG DATABRICKS_CLIENT_ID PROMOTER_CLIENT_ID DEV_PIPELINE_ID
            PROD_PIPELINE_ID MLFLOW_EXPERIMENT GOOGLE_CLOUD_PROJECT GOOGLE_CLOUD_LOCATION BUILDER_MODEL SPEC_MODEL
            CRITIC_MODEL CRITIC_FALLBACK_MODEL OPS_CRITIC_MODEL CRITIC_LOCATION MAX_LIVE_RUNS_PER_DAY AGENT_KILL_SWITCH TOKEN_BUDGET OPS_TOKEN_BUDGET RUN_DEADLINE_S)
REQUIRED_PLAIN_KEYS=(DATABRICKS_HOST SQL_WAREHOUSE_ID DATABRICKS_CLIENT_ID DEV_PIPELINE_ID PROD_PIPELINE_ID)
LOCAL_ONLY_KEYS=(ADMIN_PROFILE LAKEHOUSE_EVAL_CACHE MCP_URL)   # setup scripts / evals / local only: not deployed

# ---------------------------------------------------------------------------------------------- tools
if [[ -z "${GCLOUD:-}" ]]; then
  if command -v gcloud >/dev/null 2>&1; then GCLOUD=gcloud; else GCLOUD=/usr/local/bin/gcloud; fi
fi
if [[ -z "${UV:-}" ]]; then
  if command -v uv >/dev/null 2>&1; then UV=uv; else UV="$HOME/.local/bin/uv"; fi
fi
export CLOUDSDK_CORE_DISABLE_PROMPTS=1

log() { printf '%s\n' "$*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# Run a command, or print it with DRY_RUN=1. Never pass secret values through here (they would be printed).
run() {
  if [[ "$DRY_RUN" == 1 ]]; then
    printf '+' >&2; printf ' %q' "$@" >&2; printf '\n' >&2
  else
    "$@"
  fi
}

gc() { run "$GCLOUD" "$@" --project "$PROJECT_ID"; }

# Read-only probe: true if the gcloud describe/list call succeeds. With DRY_RUN=1 it reports "absent", so the
# dry run shows every create command.
exists() {
  [[ "$DRY_RUN" == 1 ]] && return 1
  "$GCLOUD" "$@" --project "$PROJECT_ID" >/dev/null 2>&1
}

in_list() { local x="$1"; shift; local y; for y in "$@"; do [[ "$x" == "$y" ]] && return 0; done; return 1; }

secret_id() {  # DATABRICKS_CLIENT_SECRET -> lakehouse-databricks-client-secret
  printf '%s-%s' "$SECRET_PREFIX" "$(printf '%s' "$1" | tr 'A-Z_' 'a-z-')"
}

# ---------------------------------------------------------------------------------------------- .env access
# python-dotenv through the project's venv: exactly how config.py parses the file.
_DOTENV_PY='import sys
from dotenv import dotenv_values
v = (dotenv_values(sys.argv[1]).get(sys.argv[2]) or "").strip()
if not v:
    sys.exit(3)
if sys.argv[3] == "print":
    sys.stdout.write(v)'

env_has() {  # exit 0 if KEY has a non-empty value in .env. Prints nothing.
  [[ -f "$ENV_FILE" ]] || return 1
  (cd "$REPO_ROOT" && "$UV" run --frozen --quiet python -I -c "$_DOTENV_PY" "$ENV_FILE" "$1" check)
}

env_value() {  # write KEY's value to stdout (no newline). Use ONLY in a pipe or for non-secret keys.
  [[ -f "$ENV_FILE" ]] || return 3
  (cd "$REPO_ROOT" && "$UV" run --frozen --quiet python -I -c "$_DOTENV_PY" "$ENV_FILE" "$1" print)
}

check_env_example() {  # warn about keys nobody classified (a new setting would silently not be deployed)
  local key
  while IFS= read -r key; do
    in_list "$key" "${SECRET_KEYS[@]}" "${PLAIN_KEYS[@]}" "${LOCAL_ONLY_KEYS[@]}" ||
      log "WARNING: .env.example key $key is not classified in infra/common.sh (not deployed)"
  done < <(sed -nE 's/^[[:space:]]*(export[[:space:]]+)?([A-Za-z_][A-Za-z0-9_]*)=.*/\2/p' "$REPO_ROOT/.env.example")
}

git_tag() {  # image tag = short commit; refuses uncommitted changes to tracked files unless ALLOW_DIRTY=1
  local sha
  sha="$(git -C "$REPO_ROOT" rev-parse --short=7 HEAD)"
  if [[ -n "$(git -C "$REPO_ROOT" status --porcelain --untracked-files=no)" ]]; then
    [[ "${ALLOW_DIRTY:-0}" == 1 ]] || die "uncommitted changes: commit (and push) first, or ALLOW_DIRTY=1"
    sha="${sha}-dirty-$(date +%s)"
  fi
  printf '%s' "$sha"
}
