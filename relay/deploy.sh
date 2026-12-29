#!/usr/bin/env bash
# Deploys the self-hosted family relay to Google Cloud Run + Firestore Enterprise.
# Leaves the relay UNCLAIMED (protected by CLAIM_SECRET) so `python3 family_limit.py setup` on the owner's Mac claims it.
set -euo pipefail

cd "$(dirname "$0")"

PROJECT_ID="${1:-$(gcloud config get project --quiet)}"
if [ -z "${PROJECT_ID}" ]; then
  echo "Set a Google Cloud project first (gcloud config set project <PROJECT_ID>) or pass it as \$1." >&2
  exit 1
fi

SERVICE_NAME="${SERVICE_NAME:-family-relay}"
DATABASE_ID="${FIRESTORE_DATABASE:-family-relay-db}"
CLAIM_SECRET="${CLAIM_SECRET:-$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')}"

STARTER_TAG="$(gcloud resource-manager tags bindings list \
  --parent="//cloudresourcemanager.googleapis.com/projects/${PROJECT_ID}" \
  --effective \
  --filter="namespacedTagValue=google/system:managedBy/GCP-SaaS" \
  --format="value(namespacedTagValue)" \
  --quiet 2>/dev/null || true)"

PREF_TAG="$(gcloud resource-manager tags bindings list \
  --parent="//cloudresourcemanager.googleapis.com/projects/${PROJECT_ID}" \
  --effective \
  --filter="namespacedTagValue~preferred-region" \
  --format="value(namespacedTagValue)" \
  --quiet 2>/dev/null || true)"
REGION="${REGION:-${PREF_TAG##*/}}"
REGION="${REGION:-us-east1}"

echo "Project: ${PROJECT_ID} | Region: ${REGION} | Service: ${SERVICE_NAME} | Database: ${DATABASE_ID}"

BILLING_ARGS=()
if [ -n "${CLOUDSDK_AUTH_ACCESS_TOKEN:-}${CLOUDSDK_AUTH_ACCESS_TOKEN_FILE:-}" ]; then
  BILLING_ARGS+=(--billing-project="${PROJECT_ID}")
fi

if ! gcloud firestore databases describe --database="${DATABASE_ID}" --project="${PROJECT_ID}" "${BILLING_ARGS[@]}" --quiet >/dev/null 2>&1; then
  DB_EXTRA=()
  if [ -n "${STARTER_TAG}" ]; then
    DB_EXTRA+=(--free-tier-limited)
  fi
  CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud firestore databases create \
    --project="${PROJECT_ID}" \
    "${BILLING_ARGS[@]}" \
    --database="${DATABASE_ID}" \
    --location="${REGION}" \
    --edition=enterprise \
    --enable-firestore-data-access \
    --enable-realtime-updates \
    "${DB_EXTRA[@]}" \
    --quiet
fi

# Enable 12-hour automatic TTL deletion on messages.expire_at (async index operation; safe if already enabled).
gcloud firestore fields ttls update expire_at \
  --collection-group=messages \
  --database="${DATABASE_ID}" \
  --project="${PROJECT_ID}" \
  "${BILLING_ARGS[@]}" \
  --enable-ttl \
  --async \
  --quiet >/dev/null 2>&1 || true

gcloud alpha firebase security-rules release "cloud.firestore/${DATABASE_ID}" \
  --source=firestore.rules \
  --project="${PROJECT_ID}" \
  "${BILLING_ARGS[@]}" \
  --quiet

rm -rf ./vendor
python3 -m pip install --target ./vendor -r requirements.txt \
  --platform manylinux2014_x86_64 \
  --implementation cp \
  --python-version 3.14 \
  --only-binary=:all: \
  --quiet

if [ ! -d ./vendor ] || [ -z "$(ls -A ./vendor)" ]; then
  echo "Failed to vendor Python dependencies into relay/vendor." >&2
  exit 1
fi

RUN_EXTRA=()
if [ -n "${STARTER_TAG}" ]; then
  RUN_EXTRA+=(--max=1 --no-cpu-boost)
fi

ENV_VARS="FIRESTORE_DATABASE=${DATABASE_ID},CLAIM_SECRET=${CLAIM_SECRET}"
if [ -n "${RELAY_COLLECTION_PREFIX:-}" ]; then
  ENV_VARS="${ENV_VARS},RELAY_COLLECTION_PREFIX=${RELAY_COLLECTION_PREFIX}"
fi

CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF gcloud alpha run deploy "${SERVICE_NAME}" \
  --project="${PROJECT_ID}" \
  "${BILLING_ARGS[@]}" \
  --source . \
  --no-build \
  --base-image=python314 \
  --run-upload \
  --region="${REGION}" \
  --allow-unauthenticated \
  --update-env-vars "${ENV_VARS}" \
  "${RUN_EXTRA[@]}" \
  --labels=managed-by=antigravity \
  --quiet

SERVICE_URL="$(gcloud run services describe "${SERVICE_NAME}" \
  --project="${PROJECT_ID}" \
  "${BILLING_ARGS[@]}" \
  --region="${REGION}" \
  --format="value(status.url)" \
  --quiet)"

echo "Deployed unclaimed relay at: ${SERVICE_URL}"
echo "Paste this into setup (python3 family_limit.py setup): ${SERVICE_URL}#${CLAIM_SECRET}"
