#!/usr/bin/env bash
# Create or update the app's Secret Manager secrets from the local .env, without ever printing a value.
#
#   export PROJECT_ID=<gcp project>
#   infra/secrets.sh                 all secret keys (see SECRET_KEYS in infra/common.sh)
#   infra/secrets.sh RUN_PASSCODE    only the named keys (rotation)
#
# Each value goes from python-dotenv straight into `gcloud secrets versions add --data-file=-` through a pipe: it is
# never an argument, a shell variable, a log line or a file. Secret ids are lakehouse-<key, lowercase, dashes>.
# The runtime service account (infra/deploy.sh setup) gets secretAccessor on each secret, nothing wider.
#
# Cloud Run reads `:latest` when an instance starts, so after a rotation deploy a new revision:
#   infra/deploy.sh deploy <current tag>
# Billing: $0.06 per active secret version per month after the free 6; each run of this script adds one version
# per key (old versions can be disabled/destroyed in the console once the new revision is healthy).
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

[[ -f "$ENV_FILE" ]] || die "no $ENV_FILE"
check_env_example
if [[ "$DRY_RUN" != 1 ]]; then
  "$GCLOUD" iam service-accounts describe "$RUNTIME_SA" --project "$PROJECT_ID" >/dev/null 2>&1 ||
    die "runtime service account $RUNTIME_SA not found: run infra/deploy.sh setup first"
fi

keys=("$@")
[[ ${#keys[@]} -gt 0 ]] || keys=("${SECRET_KEYS[@]}")

for key in "${keys[@]}"; do
  in_list "$key" "${SECRET_KEYS[@]}" || die "$key is not a secret key (SECRET_KEYS in infra/common.sh)"
  sid="$(secret_id "$key")"
  if ! env_has "$key"; then
    if in_list "$key" "${REQUIRED_SECRET_KEYS[@]}"; then die "$key is empty in $ENV_FILE"; fi
    log "skip $key: empty in .env (the feature it gates stays off)"
    continue
  fi
  if ! exists secrets describe "$sid"; then
    gc secrets create "$sid" --replication-policy=automatic --labels=app=lakehouse-agent
  fi
  if [[ "$DRY_RUN" == 1 ]]; then
    log "+ <value of $key from .env> | $GCLOUD secrets versions add $sid --data-file=- --project $PROJECT_ID"
  else
    env_value "$key" | "$GCLOUD" secrets versions add "$sid" --data-file=- --project "$PROJECT_ID"
  fi
  gc secrets add-iam-policy-binding "$sid" --member="serviceAccount:$RUNTIME_SA" \
    --role=roles/secretmanager.secretAccessor --condition=None --format=none
  log "ok $key -> $sid"
done
