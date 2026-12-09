#!/usr/bin/env bash
# Deploy Lakehouse Agent to Cloud Run. Run from anywhere; needs `gcloud auth login` as a project owner/editor.
#
#   export PROJECT_ID=<gcp project>  [REGION=us-west1]
#   infra/deploy.sh setup           one time: APIs, Artifact Registry repo (+ cleanup policy), runtime service account
#   infra/secrets.sh                one time (and on rotation): Secret Manager secrets from .env
#   infra/deploy.sh build           Cloud Build: offline tests + image -> Artifact Registry (no deploy)
#   infra/deploy.sh deploy [TAG]    full service config (env, secrets, limits) on image TAG (default: HEAD's short sha)
#   infra/deploy.sh all             build + deploy
#   infra/deploy.sh url | revisions | rollback REVISION | latest
#
# Options (env): DRY_RUN=1 prints the commands instead of running them; CPU_ALWAYS_ON=1 (the default) deploys with
# --no-cpu-throttling (instance-based billing; see docs/DEPLOY.md), CPU_ALWAYS_ON=0 throttles outside requests; ALLOW_DIRTY=1 builds uncommitted changes.
#
# Why these settings:
#   --max-instances 1   run locks, the dev-pipeline lock and stream tickets live in process memory
#   --timeout 3600      a build streams over SSE for up to ~15 min; promotions wait on pipeline updates
#   --min-instances 0   scale to zero between demos (cost); first request after idle is a cold start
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

cmd_deploy() {
  local tag="${1:-}"
  [[ -n "$tag" ]] || tag="$(git -C "$REPO_ROOT" rev-parse --short=7 HEAD)"
  check_env_example
  [[ -f "$ENV_FILE" || "$DRY_RUN" == 1 ]] || die "no $ENV_FILE (plain settings are read from it)"
  local envs secs
  envs="$(env_vars_arg)"
  secs="$(secrets_arg)"
  local cpu_flag=--cpu-throttling
  [[ "${CPU_ALWAYS_ON:-1}" == 1 ]] && cpu_flag=--no-cpu-throttling   # default on (decided 12/6 for the demo)
  log "== Deploy $SERVICE ($REGION) image $IMAGE:$tag"
  log "   env: $(printf '%s' "$envs" | sed -E 's/^\^@@\^//; s/=[^@]*(@@|$)/ /g')"   # names only
  log "   secrets: $(printf '%s' "$secs" | sed -E 's/=[^,]*//g; s/,/ /g')"
  gc run deploy "$SERVICE" --image "$IMAGE:$tag" --region "$REGION" \
    --service-account "$RUNTIME_SA" \
    --max-instances 1 --min-instances 0 --concurrency 80 \
    --timeout 3600 --memory 1Gi --cpu 1 --cpu-boost "$cpu_flag" \
    --allow-unauthenticated --port 8080 \
    --set-env-vars "$envs" --set-secrets "$secs" \
    --labels "app=lakehouse-agent,commit-sha=$tag"
  cmd_url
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
  url) cmd_url ;;
  revisions) cmd_revisions ;;
  rollback) shift; cmd_rollback "${1:-}" ;;
  latest) cmd_latest ;;
  *) sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
