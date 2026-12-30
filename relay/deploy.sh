#!/usr/bin/env bash
# Deploys or updates the family relay on Cloud Run + Firestore Enterprise.
# On initial deploy, leaves the relay UNCLAIMED behind CLAIM_SECRET so `python3 family_limit.py setup`
# on the owner's Mac claims it. Re-running updates code without rotating CLAIM_SECRET. Works with macOS bash 3.2.
set -euo pipefail
cd "$(dirname "$0")"

export CLOUDSDK_CORE_PROJECT="${1:-$(gcloud config get project --quiet)}"
[ -n "$CLOUDSDK_CORE_PROJECT" ] || { echo "Set a project (gcloud config set project <ID>) or pass it as \$1." >&2; exit 1; }
export CLOUDSDK_CORE_DISABLE_PROMPTS=1 CLOUDSDK_CORE_INTERACTIVE_UX_STYLE=OFF
gcloud alpha run --help >/dev/null 2>&1 || { echo "Install the gcloud alpha component first: gcloud components install alpha" >&2; exit 1; }

SERVICE="${SERVICE_NAME:-family-relay}"
DB="${FIRESTORE_DATABASE:-family-relay-db}"
EXPLICIT_SECRET="${CLAIM_SECRET:-}"
tag() { gcloud resource-manager tags bindings list --effective --filter="namespacedTagValue$1" --format='value(namespacedTagValue)' \
  --parent="//cloudresourcemanager.googleapis.com/projects/$CLOUDSDK_CORE_PROJECT" 2>/dev/null | head -1 || true; }
STARTER="$(tag =google/system:managedBy/GCP-SaaS)"
PREF="$(tag '~preferred-region')"
REGION="${REGION:-${PREF##*/}}"
REGION="${REGION:-us-east1}"
# Access-token auth needs an explicit quota project after tag lookup (which must omit billing-project).
[ -z "${CLOUDSDK_AUTH_ACCESS_TOKEN:-}${CLOUDSDK_AUTH_ACCESS_TOKEN_FILE:-}" ] || export CLOUDSDK_BILLING_QUOTA_PROJECT="$CLOUDSDK_CORE_PROJECT"
echo "Project: $CLOUDSDK_CORE_PROJECT | Region: $REGION | Service: $SERVICE | Database: $DB"

if ! DB_ERR="$(gcloud firestore databases describe --database="$DB" 2>&1 >/dev/null)"; then
  case "$DB_ERR" in
    *NOT_FOUND*|*"does not exist"*|*"not found"*)
      gcloud firestore databases create --database="$DB" --location="$REGION" --edition=enterprise \
        --enable-firestore-data-access ${STARTER:+--free-tier-limited}
      ;;
    *)
      echo "$DB_ERR" >&2
      exit 1
      ;;
  esac
fi
# Starter Tier has no free Managed TTL (relay/main.py sweeps expired docs itself); billed projects can also enable TTL.
[ -n "$STARTER" ] || gcloud firestore fields ttls update expire_at --collection-group=messages --database="$DB" --enable-ttl --async >/dev/null 2>&1 || true
if [ -n "$STARTER" ]; then
  gcloud alpha firebase security-rules release "cloud.firestore/$DB" --source=firestore.rules
else
  gcloud alpha firebase security-rules release "cloud.firestore/$DB" --source=firestore.rules ||
    echo "Warning: could not release Firestore rules (enable firebaserules.googleapis.com if Firebase client SDKs are used)." >&2
fi

EXISTING_URL=""
SVC_ERR_FILE="$(mktemp)"
if EXISTING_URL="$(gcloud run services describe "$SERVICE" --region="$REGION" --format='value(status.url)' 2>"$SVC_ERR_FILE")"; then
  rm -f "$SVC_ERR_FILE"
else
  SVC_ERR="$(cat "$SVC_ERR_FILE")"
  rm -f "$SVC_ERR_FILE"
  case "$SVC_ERR" in
    *NOT_FOUND*|*"Cannot find service"*|*"not found"*|*"does not exist"*)
      EXISTING_URL=""
      ;;
    *)
      echo "$SVC_ERR" >&2
      exit 1
      ;;
  esac
fi
ENV_VARS="FIRESTORE_DATABASE=$DB${RELAY_COLLECTION_PREFIX:+,RELAY_COLLECTION_PREFIX=$RELAY_COLLECTION_PREFIX}"
CLAIM_SECRET="$EXPLICIT_SECRET"
if [ -z "$EXISTING_URL" ] || [ -n "$EXPLICIT_SECRET" ]; then
  CLAIM_SECRET="${CLAIM_SECRET:-$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')}"
  ENV_VARS="$ENV_VARS,CLAIM_SECRET=$CLAIM_SECRET"
fi

rm -rf vendor
python3 -m pip install --quiet --target vendor -r requirements.txt \
  --platform manylinux2014_x86_64 --implementation cp --python-version 3.14 --only-binary=:all:

gcloud alpha run deploy "$SERVICE" --source . --no-build --base-image=python314 --run-upload \
  --region="$REGION" --allow-unauthenticated --labels=managed-by=antigravity --max=1 ${STARTER:+--no-cpu-boost} \
  --update-env-vars "$ENV_VARS"

URL="$(gcloud run services describe "$SERVICE" --region="$REGION" --format='value(status.url)')"
if [ -n "$EXISTING_URL" ] && [ -z "$EXPLICIT_SECRET" ]; then
  echo "Updated existing relay at: $URL (existing CLAIM_SECRET preserved; no re-claim needed if already set up)."
else
  echo "Deployed unclaimed relay at: $URL"
  echo "Paste this into setup (python3 family_limit.py setup): $URL#$CLAIM_SECRET"
fi
