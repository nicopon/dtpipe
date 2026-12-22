#!/bin/sh
# Makes the lake's catalog ready for its engines: bootstraps the server, then creates the warehouse `lakehouse` over the S3
# store. compose.yaml runs it at every `up` and gives it its environment; what already exists is left as it is.
set -eu

json() { sed -n "s/.*\"$1\" *: *\"\{0,1\}\([^\",}]*\).*/\1/p"; }
management() { path="$1"; shift; curl -fsS -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" "$@" "$LAKE/management/v1/$path"; }

TOKEN="$(curl -fsS "$LAKE_OAUTH_URI" -d grant_type=client_credentials -d scope=catalog \
    --data-urlencode "client_id=$LAKE_CLIENT" --data-urlencode "client_secret=$LAKE_CLIENT_SECRET" | json access_token)"

if [ "$(management info | json bootstrapped)" != true ]; then
    management bootstrap --data '{"accept-terms-of-use": true}'
    echo "bootstrapped"
fi

if ! management warehouse | grep -q '"name" *: *"lakehouse"'; then
    management warehouse -o /dev/null --data @- <<JSON
{
  "warehouse-name": "lakehouse",
  "storage-profile": {
    "type": "s3", "flavor": "s3-compat", "bucket": "lakehouse", "region": "us-east-1",
    "endpoint": "$LAKE_STORE", "path-style-access": true, "sts-enabled": true
  },
  "storage-credential": {
    "type": "s3", "credential-type": "access-key",
    "aws-access-key-id": "$LAKE_KEY", "aws-secret-access-key": "$LAKE_SECRET"
  }
}
JSON
    echo "warehouse lakehouse created"
fi
