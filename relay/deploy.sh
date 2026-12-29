#!/usr/bin/env bash
# Deploys the family relay to Cloud Run + Firestore Enterprise, left UNCLAIMED behind CLAIM_SECRET,
# so that `python3 family_limit.py setup` on the owner's Mac claims it. Works with macOS's bash 3.2.
set -euo pipefail
cd "$(dirname "$0")"

export CLOUDSDK_CORE_PROJECT="${1:-$(gcloud config get project --quiet)}"
[ -n "$CLOUDSDK_CORE_PROJECT" ] || { echo "Set a project (gcloud config set project <ID>) or pass it as \$1." >&2; exit 1; }
export CLOUDSDK_CORE_DISABLE_PROMPTS=1 CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF

SERVICE="${SERVICE_NAME:-family-relay}"
DB="${FIRESTORE_DATABASE:-family-relay-db}"
CLAIM_SECRET="${CLAIM_SECRET:-$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')}"
tag() { gcloud resource-manager tags bindings list --effective --filter="namespacedTagValue$1" --format='value(namespacedTagValue)' \
  --parent="//cloudresourcemanager.googleapis.com/projects/$CLOUDSDK_CORE_PROJECT" 2>/dev/null | head -1 || true; }
STARTER="$(tag =google/system:managedBy/GCP-SaaS)"
PREF="$(tag '~preferred-region')"
REGION="${REGION:-${PREF##*/}}"
REGION="${REGION:-us-east1}"
# Access-token auth needs an explicit quota project after tag lookup (which must omit billing-project).
[ -z "${CLOUDSDK_AUTH_ACCESS_TOKEN:-}${CLOUDSDK_AUTH_ACCESS_TOKEN_FILE:-}" ] || export CLOUDSDK_BILLING_QUOTA_PROJECT="$CLOUDSDK_CORE_PROJECT"
echo "Project: $CLOUDSDK_CORE_PROJECT | Region: $REGION | Service: $SERVICE | Database: $DB"

gcloud firestore databases describe --database="$DB" >/dev/null 2>&1 ||
  gcloud firestore databases create --database="$DB" --location="$REGION" --edition=enterprise \
    --enable-firestore-data-access --enable-realtime-updates ${STARTER:+--free-tier-limited}
# 12-hour TTL on messages.expire_at (an async index operation; harmless if it is already on).
gcloud firestore fields ttls update expire_at --collection-group=messages --database="$DB" --enable-ttl --async >/dev/null 2>&1 || true
gcloud alpha firebase security-rules release "cloud.firestore/$DB" --source=firestore.rules

rm -rf vendor
python3 -m pip install --quiet --target vendor -r requirements.txt \
  --platform manylinux2014_x86_64 --implementation cp --python-version 3.14 --only-binary=:all:

gcloud alpha run deploy "$SERVICE" --source . --no-build --base-image=python314 --run-upload \
  --region="$REGION" --allow-unauthenticated --labels=managed-by=antigravity ${STARTER:+--max=1 --no-cpu-boost} \
  --update-env-vars "FIRESTORE_DATABASE=$DB,CLAIM_SECRET=$CLAIM_SECRET${RELAY_COLLECTION_PREFIX:+,RELAY_COLLECTION_PREFIX=$RELAY_COLLECTION_PREFIX}"

URL="$(gcloud run services describe "$SERVICE" --region="$REGION" --format='value(status.url)')"
echo "Deployed unclaimed relay at: $URL"
echo "Paste this into setup (python3 family_limit.py setup): $URL#$CLAIM_SECRET"
