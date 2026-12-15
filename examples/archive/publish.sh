#!/usr/bin/env bash
set -euo pipefail
base=${ARCHIVE_URL:-http://127.0.0.1:8092}
case "$base" in
  http://*|https://*) ;;
  *) printf '%s\n' 'ARCHIVE_URL must use HTTP or HTTPS' >&2; exit 1 ;;
esac
id=${PROJECT_ID:-84002}
project="$base/internal/v1/catalog/projects/$id"
reader() { curl -fsS -H @- "$@" <<<"Authorization: Bearer ${RESCRATCH_READ_TOKEN:-${RESCRATCH_STORAGE_TOKEN:?}}"; }
publisher() { curl -fsS -H @- "$@" <<<"Authorization: Bearer ${RESCRATCH_STORAGE_TOKEN:?}"; }
repo=$(reader "$project/sync-state" | python3 -c 'import json,sys; print(json.load(sys.stdin)["repoId"])')
objects="$base/internal/v1/repos/$repo"
publisher -X PUT "$objects" >/dev/null
source='{"targets":[]}'
sha=$(printf '%s' "$source" | sha256sum | cut -d' ' -f1)
missing=$(publisher --json "{\"objects\":[{\"algorithm\":\"sha256\",\"digest\":\"$sha\"}]}" "$objects/objects/check" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["missing"]))')
if (( missing )); then
  publisher -X PUT -H 'Content-Type: application/octet-stream' --data-binary "$source" "$objects/objects/$sha"
fi
entry="\"path\":\"project.json\",\"sha256\":\"$sha\",\"size\":${#source}"
receipt=$(publisher -X PUT --json "{\"repoId\":\"$repo\",\"observedAt\":\"2026-01-01T00:00:00Z\",\"result\":\"ok\",\"collectionStatus\":\"complete\",\"metadata\":{\"id\":$id,\"public\":true},\"source\":{\"format\":\"scratch3_json\",${entry}},\"snapshot\":{\"kind\":\"replace\",\"expectedHead\":null,\"files\":[{$entry}]}}" "$project/publications/example-1")
stored=$(reader "$project/publications/example-1")
[[ "$receipt" == "$stored" ]] && printf '%s\n' "$stored"
