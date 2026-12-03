"""Prepare Codecov's path index and line-fix inputs without checking out a fork."""

import json
import os
from pathlib import Path
import subprocess


def api(endpoint, raw=False):
    accept = "application/vnd.github.raw+json" if raw else "application/vnd.github+json"
    return subprocess.check_output(["gh", "api", "-H", f"Accept: {accept}", endpoint])


repo = os.environ["GITHUB_REPOSITORY"]
sha = os.environ["REPORT_SHA"]
root = Path(os.environ["GIT_WORK_TREE"])
root.mkdir()
tree = json.loads(api(f"repos/{repo}/git/trees/{sha}?recursive=1"))
if tree["truncated"]:
    raise RuntimeError("GitHub returned an incomplete source tree")

# Codecov CLI reads these source files to identify blank lines and comments.
source_types = {".go", ".kt", ".dart", ".php", ".c", ".cpp", ".cxx", ".h",
                ".hpp", ".m", ".swift", ".vala"}
index = bytearray()
for entry in tree["tree"]:
    if entry["type"] == "tree":
        continue
    path = Path(entry["path"])
    if path.is_absolute() or any(part.lower() in {".git", ".."} for part in path.parts):
        raise ValueError(f"Invalid Git tree path: {path!s}")
    index.extend(f"{entry['mode']} {entry['sha']}\t{entry['path']}\0".encode())
    if entry["type"] == "blob" and path.suffix in source_types:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        # All blobs are written as ordinary non-executable data, including symlinks.
        target.write_bytes(api(f"repos/{repo}/git/blobs/{entry['sha']}", raw=True))

subprocess.run(["git", "update-index", "--info-only", "-z", "--index-info"],
               cwd=root, input=index, check=True)
