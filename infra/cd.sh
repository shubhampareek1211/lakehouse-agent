#!/usr/bin/env bash
# Continuous deploy from GitHub: a Cloud Build trigger (2nd-gen repository connection) on pushes to main that runs
# cloudbuild.yaml (tests -> image -> new Cloud Run revision). One-time setup, after infra/deploy.sh all succeeded.
#
#   export PROJECT_ID=<gcp project>  [REGION=us-west1]
#   infra/cd.sh build-sa    service account the trigger runs as, with only what the build needs
#   infra/cd.sh connect     GitHub connection; prints a URL: open it, authorize, install the Cloud Build GitHub
#                           App on the lakehouse-agent repo only; then `infra/cd.sh status` until COMPLETE
#   infra/cd.sh link        register the repo under the connection
#   infra/cd.sh trigger     create the push-to-main trigger
#   infra/cd.sh run         run the trigger once on main (a real build + deploy) to prove it works
#   infra/cd.sh status      connection state + last 5 builds
#
# Why Cloud Build and not GitHub Actions: same project, no GitHub-side secrets or Workload Identity pool to
# maintain, the trigger runs as a dedicated least-privilege service account, and Pulse used the same path.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

project_number() {
  if [[ "$DRY_RUN" == 1 ]]; then printf 'PROJECT_NUMBER'; return; fi
  "$GCLOUD" projects describe "$PROJECT_ID" --format='value(projectNumber)'
}

cmd_build_sa() {
  if ! exists iam service-accounts describe "$BUILD_SA"; then
    gc iam service-accounts create "$BUILD_SA_NAME" --display-name="Lakehouse Agent (Cloud Build deploy)"
  fi
  local role
  for role in roles/run.developer roles/logging.logWriter; do   # update the service; write build logs
    run "$GCLOUD" projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$BUILD_SA" \
      --role="$role" --condition=None --format=none
  done
  gc artifacts repositories add-iam-policy-binding "$AR_REPO" --location "$REGION" \
    --member="serviceAccount:$BUILD_SA" --role=roles/artifactregistry.writer --format=none
  # A new revision runs as the runtime SA, so the deployer must be allowed to act as it (that SA only).
  gc iam service-accounts add-iam-policy-binding "$RUNTIME_SA" --member="serviceAccount:$BUILD_SA" \
    --role=roles/iam.serviceAccountUser --format=none
  log "build SA ready: $BUILD_SA"
}

cmd_connect() {
  # The Cloud Build service agent stores the GitHub OAuth token in Secret Manager when the connection is created.
  local agent; agent="service-$(project_number)@gcp-sa-cloudbuild.iam.gserviceaccount.com"
  run "$GCLOUD" projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$agent" \
    --role=roles/secretmanager.admin --condition=None --format=none
  if ! exists builds connections describe "$CB_CONNECTION" --region "$REGION"; then
    gc builds connections create github "$CB_CONNECTION" --region "$REGION"
  fi
  log "Open the URL above (if printed) in a browser, authorize Cloud Build, install the GitHub App on"
  log "$GITHUB_REPO only. Then: infra/cd.sh status   (installation stage must be COMPLETE)"
}

cmd_link() {
  if ! exists builds repositories describe "$CB_REPO_NAME" --connection "$CB_CONNECTION" --region "$REGION"; then
    gc builds repositories create "$CB_REPO_NAME" --remote-uri="https://github.com/${GITHUB_REPO}.git" \
      --connection "$CB_CONNECTION" --region "$REGION"
  fi
}

cmd_trigger() {
  local repo="projects/$PROJECT_ID/locations/$REGION/connections/$CB_CONNECTION/repositories/$CB_REPO_NAME"
  if exists builds triggers describe "$TRIGGER_NAME" --region "$REGION"; then
    log "trigger $TRIGGER_NAME exists"; return
  fi
  # Docs-only and eval-only pushes don't rebuild (they don't change the image).
  gc builds triggers create github --name "$TRIGGER_NAME" --region "$REGION" \
    --repository "$repo" --branch-pattern '^main$' --build-config cloudbuild.yaml \
    --service-account "projects/$PROJECT_ID/serviceAccounts/$BUILD_SA" \
    --substitutions "_REGION=$REGION,_SERVICE=$SERVICE,_AR_REPO=$AR_REPO,_DEPLOY=true" \
    --ignored-files '**/*.md,docs/**,evals/**' --include-logs-with-status \
    --description "Lakehouse Agent: test, build, deploy on push to main"
}

cmd_run() {
  gc builds triggers run "$TRIGGER_NAME" --region "$REGION" --branch main
}

cmd_status() {
  if [[ "$DRY_RUN" == 1 ]]; then log "+ (connection state, recent builds)"; return; fi
  "$GCLOUD" builds connections describe "$CB_CONNECTION" --region "$REGION" --project "$PROJECT_ID" \
    --format='value(installationState.stage, installationState.message, installationState.actionUri)' || true
  "$GCLOUD" builds list --region "$REGION" --project "$PROJECT_ID" --limit 5 \
    --format='table(id, status, substitutions.SHORT_SHA, createTime)' || true
}

case "${1:-}" in
  build-sa) cmd_build_sa ;;
  connect) cmd_connect ;;
  link) cmd_link ;;
  trigger) cmd_trigger ;;
  run) cmd_run ;;
  status) cmd_status ;;
  *) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
