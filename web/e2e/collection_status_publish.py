"""Publish two source versions to an isolated Archive using the documented client."""

import os
from pathlib import Path
import subprocess
import sys

script = Path(__file__).resolve().parents[2] / "examples/archive/publish.sh"
env = dict(os.environ, ARCHIVE_URL=sys.argv[1], PROJECT_ID="9007199254740993",
           MIRROR_DEMO="0", SECOND_VERSION="1")
subprocess.run(["bash", str(script)], env=env, check=True)
