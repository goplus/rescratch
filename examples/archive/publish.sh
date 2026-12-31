#!/usr/bin/env bash
# Run against an isolated Archive bucket and database. Never print upload grants.
set -euo pipefail
exec python3 - <<'PY'
import hashlib
import json
import os
import urllib.request
import uuid

base = os.getenv("ARCHIVE_URL", "http://127.0.0.1:8092").rstrip("/")
project = int(os.getenv("PROJECT_ID", "84002"))
publisher = os.environ["RESCRATCH_STORAGE_TOKEN"]
reader = os.environ["RESCRATCH_READ_TOKEN"]
work = f"/internal/v1/works/{project}"
catalog = f"/internal/v1/catalog/projects/{project}"

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None

client = urllib.request.build_opener(NoRedirect)

def call(method, path, data=None):
    headers = {"Authorization": "Bearer " + (reader if method == "GET" else publisher)}
    body = None
    if data is not None:
        body = json.dumps(data).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, body, headers, method=method)
    with client.open(req, timeout=35) as response:
        return json.load(response)

source = b'{"targets":[{"isStage":true,"costumes":[],"sounds":[]}]}'
assets = []
if os.getenv("MIRROR_DEMO") == "1":
    assets = ["bcf454acf82e4504149f7ffe07081dbc.svg"]
    source = source.replace(b'"costumes":[]', b'"costumes":[{"md5ext":"' + assets[0].encode() + b'"}]')
observation = {"repoId": f"scratch-{project}", "observedAt": "2026-01-01T00:00:00Z",
               "result": "metadata", "collectionStatus": "metadata",
               "metadata": {"id": project, "public": True, "title": "Archive demo"},
               "metrics": {"views": 1, "loves": 0, "favorites": 1, "remixes": 0}}
receipt = catalog + "/publications/example-metadata-1"
saved = call("PUT", receipt, observation)
assert call("GET", receipt) == saved
assert call("GET", catalog + "/metadata")["stats"]["views"] == 1
state = call("PUT", work)
if assets and not state.get("mirror_enabled"):
    raise SystemExit("MIRROR_DEMO requires a configured mirror")
sources = [source]
if os.getenv("SECOND_VERSION") == "1":
    sources.append(source + b"\n")
versions = [hashlib.sha256(data).hexdigest() for data in sources]
if state["version"] and state["version"] not in versions:
    raise SystemExit("Use an isolated demo project")
start = versions.index(state["version"]) + 1 if state["version"] else 0
for index in range(start, len(sources)):
    source, version = sources[index], versions[index]
    intent = {"format": "scratch3_json", "version": version, "size": len(source)}
    grant = call("POST", work + "/source", intent)
    commit = dict(intent, revision=state["revision"], operation=f"example-source-{index + 1}",
                  title="Archive demo", author="", assets=assets)
    if grant["state"] == "upload":
        if not grant["endpoint"].startswith("https://"):
            raise SystemExit("Expected HTTPS upload endpoint")
        boundary = uuid.uuid4().hex
        parts = []
        for name in ("token", "key"):
            parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{grant[name]}\r\n'.encode())
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="project.json"\r\nContent-Type: application/json\r\n\r\n'.encode())
        data = b"".join(parts) + source + f"\r\n--{boundary}--\r\n".encode()
        req = urllib.request.Request(grant["endpoint"], data, {"Content-Type": "multipart/form-data; boundary=" + boundary})
        with client.open(req, timeout=35) as response:
            response.read()
        commit["upload"] = grant["id"]
    elif grant["state"] != "stored":
        raise SystemExit("Unexpected upload grant")
    state = call("POST", work + "/publish", commit)
    assert call("POST", work + "/publish", commit) == state
version = versions[-1]
current = call("GET", work)
assert current["revision"] == state["revision"]
assert current["version"] == version and not current.get("source_missing") and not current["missing_assets"]
assert bool(current.get("on_demand")) == bool(assets)
page = call("GET", work + "/versions")
assert [row["version"] for row in page["versions"]] == sorted(versions)
assert page["versions"][0]["format"] == "scratch3_json"
# Read the actual signed object twice. Never send the Archive bearer token to Kodo.
if os.getenv("VERIFY_DOWNLOAD") == "1":
    for _ in range(2):
        obj = call("GET", work + "/versions/" + version)
        assert obj["url"].startswith("https://")
        with client.open(obj["url"], timeout=35) as response:
            raw = response.read(len(sources[-1]) + 1)
        assert raw == sources[-1] and hashlib.sha256(raw).hexdigest() == version
# An unrelated asset must never count as a successful repair.
assert call("GET", work + "/versions/" + version + "/assets/" + "0" * 32 + ".svg") is False
print(project, version, current["revision"])
PY
