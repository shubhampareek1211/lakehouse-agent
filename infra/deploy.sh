#!/usr/bin/env bash
# Deploy Lakehouse Agent to Cloud Run. Run from anywhere; needs `gcloud auth login` as a project owner/editor.
#
#   export PROJECT_ID=<gcp project>  [REGION=us-west1]
#   infra/deploy.sh setup           one time: APIs, Artifact Registry repo (+ cleanup policy), runtime service account
#   infra/secrets.sh                one time (and on rotation): Secret Manager secrets from .env
#   infra/deploy.sh build           Cloud Build: offline tests + image -> Artifact Registry (no deploy)
#   infra/deploy.sh deploy [TAG]    full service config (env, secrets, limits) on image TAG (default: HEAD's short sha).
#                                   It REPLACES every env var with the values in .env.
#   infra/deploy.sh repoint         move the live service to the Databricks workspace in .env: uploads the two service
#                                   principal secrets, then updates only the Databricks env vars (host, warehouse,
#                                   catalog, client ids, pipeline ids, MLflow experiment). Image, scaling, CPU and all
#                                   other settings stay as they are. Asks before changing anything unless YES=1.
#   infra/deploy.sh all             build + deploy
#   infra/deploy.sh url | revisions | rollback REVISION | latest
#
# Options (env): DRY_RUN=1 prints the commands instead of running them; CPU_ALWAYS_ON=1 (the default) deploys with
# --no-cpu-throttling (instance-based billing; see docs/DEPLOY.md), CPU_ALWAYS_ON=0 throttles outside requests; ALLOW_DIRTY=1 builds uncommitted changes.
# MIN_INSTANCES=0|1 (deploy; default 0, 1 keeps one warm instance). FORCE=1 lets deploy change the live daily limit
# (MAX_LIVE_RUNS_PER_DAY) or minimum instances; without it, deploy stops and shows the difference. YES=1 skips
# repoint's confirmation.
#
# Why these settings:
#   --max-instances 1   run locks, the dev-pipeline lock and stream tickets live in process memory
#   --timeout 3600      a build streams over SSE for up to ~15 min; promotions wait on pipeline updates
#   --min-instances 0   scale to zero between demos (cost); first request after idle is a cold start (MIN_INSTANCES)
#   --allow-unauthenticated   the app has its own gates: the daily budget and kill switch (live actions, no
#                             passcodes since 12/8) and MCP_TOKEN (/mcp); replay of recorded runs is public on purpose
# Continuous deploy (cloudbuild.yaml via infra/cd.sh) only swaps the image; the config set here persists.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

VERTEX_PROJECT=""

vertex_project() {  # Vertex calls go to GOOGLE_CLOUD_PROJECT from .env, else the deploy project
  if [[ -z "$VERTEX_PROJECT" ]]; then
    VERTEX_PROJECT="$(env_value GOOGLE_CLOUD_PROJECT 2>/dev/null || true)"
    VERTEX_PROJECT="${VERTEX_PROJECT:-$PROJECT_ID}"
  fi
  printf '%s' "$VERTEX_PROJECT"
}

cmd_setup() {
  log "== APIs"
  gc services enable run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com \
    secretmanager.googleapis.com aiplatform.googleapis.com iam.googleapis.com

  log "== Artifact Registry repo $AR_REPO ($REGION)"
  if ! exists artifacts repositories describe "$AR_REPO" --location "$REGION"; then
    gc artifacts repositories create "$AR_REPO" --repository-format=docker --location "$REGION" \
      --description="Lakehouse Agent images"
  fi
  # Keep the 5 newest images, delete the rest after 7 days (each image is several hundred MB).
  gc artifacts repositories set-cleanup-policies "$AR_REPO" --location "$REGION" \
    --policy="$REPO_ROOT/infra/ar-cleanup-policy.json"

  log "== Runtime service account $RUNTIME_SA"
  if ! exists iam service-accounts describe "$RUNTIME_SA"; then
    gc iam service-accounts create "$RUNTIME_SA_NAME" --display-name="Lakehouse Agent (Cloud Run runtime)"
  fi
  # Gemini (ADK and the LiteLLM critic) and DeepSeek MaaS (LiteLLM) all call Vertex AI with this identity (ADC on Cloud Run).
  local vp; vp="$(vertex_project)"
  run "$GCLOUD" projects add-iam-policy-binding "$vp" --member="serviceAccount:$RUNTIME_SA" \
    --role=roles/aiplatform.user --condition=None --format=none
  [[ "$vp" == "$PROJECT_ID" ]] || log "NOTE: Vertex project $vp differs from deploy project $PROJECT_ID (granted there)"
  log "setup done. Next: infra/secrets.sh"
}

cmd_build() {
  local tag="${1:?image tag}"
  log "== Cloud Build: tests + image $IMAGE:$tag (no deploy)"
  # Same cloudbuild.yaml as continuous deploy, with the deploy step switched off: deploy.sh owns the config.
  # The upload skips .env, .git, .venv and .claude (infra/.gcloudignore); paths are relative to the repo root.
  (cd "$REPO_ROOT" && gc builds submit . --config=cloudbuild.yaml --ignore-file=infra/.gcloudignore \
    --substitutions="_DEPLOY=false,_REGION=$REGION,_SERVICE=$SERVICE,_AR_REPO=$AR_REPO,SHORT_SHA=$tag")
  log "built $IMAGE:$tag   (deploy it: infra/deploy.sh deploy $tag)"
}

env_vars_arg() {  # --set-env-vars value with a custom delimiter (values may contain commas or slashes)
  local key val out="^@@^GOOGLE_GENAI_USE_VERTEXAI=TRUE"
  for key in "${PLAIN_KEYS[@]}"; do
    if [[ "$key" == GOOGLE_CLOUD_PROJECT ]]; then
      val="$(vertex_project)"
    else
      val="$(env_value "$key" 2>/dev/null || true)"
    fi
    if [[ -z "$val" ]]; then
      in_list "$key" "${REQUIRED_PLAIN_KEYS[@]}" && die "$key is empty in $ENV_FILE"
      continue
    fi
    [[ "$val" != *"@@"* ]] || die "$key contains '@@' (the env-var delimiter)"
    out+="@@${key}=${val}"
  done
  printf '%s' "$out"
}

secrets_arg() {  # KEY=secret-id:latest for every secret that exists with a version
  local key sid out=""
  for key in "${SECRET_KEYS[@]}"; do
    sid="$(secret_id "$key")"
    if { [[ "$DRY_RUN" == 1 ]] && env_has "$key"; } || { [[ "$DRY_RUN" != 1 ]] &&
        "$GCLOUD" secrets versions describe latest --secret "$sid" --project "$PROJECT_ID" \
          --format='value(state)' 2>/dev/null | grep -qx ENABLED; }; then
      out+="${out:+,}${key}=${sid}:latest"
    elif in_list "$key" "${REQUIRED_SECRET_KEYS[@]}"; then
      die "secret $sid has no enabled version: run infra/secrets.sh"
    else
      log "NOTE: $sid not set: the feature it gates stays off (e.g. promotion without PROMOTER_CLIENT_SECRET)"
    fi
  done
  printf '%s' "$out"
}

# Read-only: compare the live service with what a deploy would set. Prints one line per difference in the plain env
# vars (all non-secret) and in min instances; exit 1 if the daily limit or min instances would change.
_DRIFT_PY='import json, sys
live = json.load(sys.stdin)
t = live["spec"]["template"]
env = {e["name"]: e.get("value") for e in t["spec"]["containers"][0].get("env", []) if "value" in e}
arg = sys.argv[1][4:] if sys.argv[1].startswith("^@@^") else sys.argv[1]
new = dict(kv.split("=", 1) for kv in arg.split("@@") if kv)
guarded = False
for k in sorted(set(env) | set(new)):
    if env.get(k) != new.get(k):
        print(f"   {k}: live {env.get(k)!r} -> deploy {new.get(k)!r}", file=sys.stderr)
        guarded |= k == "MAX_LIVE_RUNS_PER_DAY"
live_min = t["metadata"].get("annotations", {}).get("autoscaling.knative.dev/minScale", "0")
if live_min != sys.argv[2]:
    print(f"   min instances: live {live_min} -> deploy {sys.argv[2]}", file=sys.stderr)
    guarded = True
sys.exit(1 if guarded else 0)'

check_drift() {  # check_drift ENVS MIN ; skipped in a dry run or when the service can't be read
  [[ "$DRY_RUN" == 1 ]] && return 0
  local live
  live="$("$GCLOUD" run services describe "$SERVICE" --region "$REGION" --project "$PROJECT_ID" \
    --format=json 2>/dev/null)" || { log "NOTE: could not read the live service; deploying without a drift check"; return 0; }
  log "   live vs this deploy (deploy replaces every env var; to change only the workspace: infra/deploy.sh repoint):"
  if printf '%s' "$live" | python3 -c "$_DRIFT_PY" "$1" "$2"; then
    return 0
  fi
  [[ "${FORCE:-0}" == 1 ]] || die "this deploy would change the live daily limit or min instances (above). \
Set them in .env / MIN_INSTANCES to match, or rerun with FORCE=1."
  log "   FORCE=1: deploying anyway"
}

cmd_deploy() {
  local tag="${1:-}"
  [[ -n "$tag" ]] || tag="$(git -C "$REPO_ROOT" rev-parse --short=7 HEAD)"
  local min="${MIN_INSTANCES:-0}"
  [[ "$min" == 0 || "$min" == 1 ]] || die "MIN_INSTANCES must be 0 or 1 (max instances is 1), got '$min'"
  check_env_example
  [[ -f "$ENV_FILE" || "$DRY_RUN" == 1 ]] || die "no $ENV_FILE (plain settings are read from it)"
  local envs secs
  envs="$(env_vars_arg)"
  secs="$(secrets_arg)"
  local cpu_flag=--cpu-throttling
  [[ "${CPU_ALWAYS_ON:-1}" == 1 ]] && cpu_flag=--no-cpu-throttling   # default on (decided 12/6 for the demo)
  log "== Deploy $SERVICE ($REGION) image $IMAGE:$tag, min instances $min"
  log "   env: $(printf '%s' "$envs" | sed -E 's/^\^@@\^//; s/=[^@]*(@@|$)/ /g')"   # names only
  log "   secrets: $(printf '%s' "$secs" | sed -E 's/=[^,]*//g; s/,/ /g')"
  check_drift "$envs" "$min"
  gc run deploy "$SERVICE" --image "$IMAGE:$tag" --region "$REGION" \
    --service-account "$RUNTIME_SA" \
    --max-instances 1 --min-instances "$min" --concurrency 80 \
    --timeout 3600 --memory 1Gi --cpu 1 --cpu-boost "$cpu_flag" \
    --allow-unauthenticated --port 8080 \
    --set-env-vars "$envs" --set-secrets "$secs" \
    --labels "app=lakehouse-agent,commit-sha=$tag"
  cmd_url
}

# repoint: the Databricks workspace settings, all non-secret (the two client secrets go through secrets.sh).
REPOINT_KEYS=(DATABRICKS_HOST SQL_WAREHOUSE_ID CATALOG DATABRICKS_CLIENT_ID PROMOTER_CLIENT_ID DEV_PIPELINE_ID
              PROD_PIPELINE_ID MLFLOW_EXPERIMENT)
REPOINT_OPTIONAL=(MLFLOW_EXPERIMENT)
REPOINT_SECRETS=(DATABRICKS_CLIENT_SECRET PROMOTER_CLIENT_SECRET)

confirm() {  # confirm PROMPT ; YES=1 or a dry run answers yes; a non-interactive shell without YES=1 stops
  [[ "${YES:-0}" == 1 || "$DRY_RUN" == 1 ]] && return 0
  [[ -t 0 ]] || die "not a terminal: rerun with YES=1 to confirm"
  local answer
  read -r -p "$1 [y/N] " answer
  [[ "$answer" == y || "$answer" == Y || "$answer" == yes ]] || die "stopped: nothing changed"
}

cmd_repoint() {
  [[ -f "$ENV_FILE" || "$DRY_RUN" == 1 ]] || die "no $ENV_FILE (the workspace settings are read from it)"
  local key val envs="" secs="" present=()
  log "== Repoint $SERVICE ($REGION) to the Databricks workspace in $ENV_FILE"
  for key in "${REPOINT_KEYS[@]}"; do
    val="$(env_value "$key" 2>/dev/null || true)"
    if [[ -z "$val" ]]; then
      in_list "$key" "${REPOINT_OPTIONAL[@]}" && { log "   skip $key: empty in .env (live value kept)"; continue; }
      die "$key is empty in $ENV_FILE"
    fi
    [[ "$val" != *"@@"* ]] || die "$key contains '@@' (the env-var delimiter)"
    envs+="${envs:+@@}${key}=${val}"
    log "   $key=$val"   # non-secret: host, ids, catalog, paths
  done
  for key in "${REPOINT_SECRETS[@]}"; do
    if env_has "$key"; then
      present+=("$key")
      secs+="${secs:+,}${key}=$(secret_id "$key"):latest"
      log "   $key -> new version of $(secret_id "$key") (value not shown)"
    elif in_list "$key" "${REQUIRED_SECRET_KEYS[@]}"; then
      die "$key is empty in $ENV_FILE"
    else
      log "   skip $key: empty in .env (the feature it gates stays off)"
    fi
  done
  log "   unchanged: image, min/max instances, CPU, the daily limit, models, MCP_TOKEN and every other setting"
  log "   a new revision starts; a run that is live right now is cut off"
  confirm "Repoint the live service to this workspace?"
  "$REPO_ROOT/infra/secrets.sh" "${present[@]}"   # never empty: DATABRICKS_CLIENT_SECRET is required above
  # --update-secrets re-pins the secrets to :latest, so the new revision reads the versions just added
  gc run services update "$SERVICE" --region "$REGION" --update-env-vars "^@@^$envs" --update-secrets "$secs"
  cmd_url
  log "Next: infra/smoke.sh (a new workspace has an empty History: make one run, then rerun it)"
}

cmd_url() {
  if [[ "$DRY_RUN" == 1 ]]; then log "+ (service URL)"; return; fi
  "$GCLOUD" run services describe "$SERVICE" --region "$REGION" --project "$PROJECT_ID" --format='value(status.url)'
}

cmd_revisions() {
  gc run revisions list --service "$SERVICE" --region "$REGION" --limit 10 \
    --format='table(metadata.name, metadata.labels."commit-sha", status.conditions[0].status, metadata.creationTimestamp)'
}

cmd_rollback() {  # pin 100% of traffic to a known-good revision (from `revisions`)
  local rev="${1:?usage: deploy.sh rollback REVISION}"
  gc run services update-traffic "$SERVICE" --region "$REGION" --to-revisions "$rev=100"
  log "Traffic pinned to $rev. New deploys will NOT get traffic until: infra/deploy.sh latest"
}

cmd_latest() {  # undo a rollback: send traffic to the newest revision again
  gc run services update-traffic "$SERVICE" --region "$REGION" --to-latest
}

case "${1:-}" in
  setup) cmd_setup ;;
  build) TAG="$(git_tag)"; cmd_build "$TAG" ;;
  deploy) shift; cmd_deploy "${1:-}" ;;
  all) TAG="$(git_tag)"; cmd_build "$TAG"; cmd_deploy "$TAG" ;;
  repoint) cmd_repoint ;;
  url) cmd_url ;;
  revisions) cmd_revisions ;;
  rollback) shift; cmd_rollback "${1:-}" ;;
  latest) cmd_latest ;;
  *) awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; exit 2 ;;
esac
