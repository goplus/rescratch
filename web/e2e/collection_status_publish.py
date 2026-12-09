"""Publish two fixture versions and repair the first through a local Catalog."""

from hashlib import md5, sha256
import json
import os
import sys
from urllib.request import Request, urlopen

base = sys.argv[1].rstrip("/")
token = os.environ["RESCRATCH_STORAGE_TOKEN"]
project_id = 9007199254740993
repo_id = f"scratch-{project_id}"
repo = f"/internal/v1/repos/{repo_id}"
catalog = f"/internal/v1/catalog/projects/{project_id}/publications"

def request(path, data=None, kind=None, digest=None):
    headers = {"Authorization": f"Bearer {token}"}
    if kind:
        headers["Content-Type"] = kind
    if digest:
        headers["X-Content-MD5"] = digest
    with urlopen(Request(base + path, data=data, headers=headers, method="PUT"), timeout=10) as resp:
        return json.loads(resp.read()) if kind == "application/json" else None

def upload(path, data, digest=None):
    sha = sha256(data).hexdigest()
    request(f"{repo}/objects/{sha}", data, "application/octet-stream", digest)
    return dict(path=path, sha256=sha, size=len(data))

def publish(key, at, source, head, status, assets=None, extra_file=None):
    files = [source] if extra_file is None else [source, extra_file]
    body = dict(observedAt=at, result="ok", collectionStatus=status, repoId=repo_id,
                metadata=dict(id=project_id, public=True, title="归档验收作品"),
                source=dict(source, format="scratch3_json"),
                snapshot=dict(kind="replace", expectedHead=head, files=files))
    if assets:
        body["assets"] = assets
    return request(f"{catalog}/{key}", json.dumps(body).encode(), "application/json")

request(repo)
a = upload("project.json", b"{}")
b = upload("project.json", b"{ }")
asset_bytes = b"<svg/>"
digest = md5(asset_bytes).hexdigest()
asset = f"{digest}.svg"
first = publish("archive-test-a", "2026-12-07T01:00:00Z", a, None, "partial",
                [dict(md5ext=asset, status="missing")])
second = publish("archive-test-b", "2026-12-07T02:00:00Z", b, first["commitId"], "complete")
extra = upload(asset, asset_bytes, digest)
publish("archive-test-repair-a", "2026-12-07T03:00:00Z", a, second["commitId"], "complete",
        [dict(md5ext=asset, status="ok", sha256=extra["sha256"], size=extra["size"])], extra)
