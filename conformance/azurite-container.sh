#!/bin/sh
# Creates a blob container in Azurite. The request must be signed with Shared Key.
set -eu

container=$1
endpoint=${2:-http://127.0.0.1:10000}
account=devstoreaccount1
# The well-known Azurite key from https://learn.microsoft.com/en-us/azure/storage/common/storage-connect-azurite
key=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==
version=2021-08-06
date=$(LC_ALL=C date -u '+%a, %d %b %Y %H:%M:%S GMT')

hex_key=$(printf '%s' "$key" | openssl base64 -d -A | od -An -v -tx1 | tr -d ' \n')
string_to_sign=$(printf 'PUT\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:%s\nx-ms-version:%s\n/%s/%s/%s\nrestype:container' \
  "$date" "$version" "$account" "$account" "$container")
signature=$(printf '%s' "$string_to_sign" |
  openssl dgst -sha256 -mac HMAC -macopt "hexkey:$hex_key" -binary | openssl base64 -A)

status=$(curl -s -o /dev/null -w '%{http_code}' -X PUT \
  -H "x-ms-date: $date" -H "x-ms-version: $version" -H 'Content-Length: 0' \
  -H "Authorization: SharedKey $account:$signature" \
  "$endpoint/$account/$container?restype=container")

case $status in
  201 | 409) ;;
  *) echo "creating container $container failed with HTTP $status" >&2; exit 1 ;;
esac
