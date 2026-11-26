"""Exercise the 1,000-ID CLI offline using simulated Scratch metadata."""
from collections import Counter
from contextlib import redirect_stdout
import hashlib
import io
from itertools import islice
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

import sample_manifest as sampler


class ManifestTest(unittest.TestCase):
    def test_committed_pilot(self):
        manifest = sampler.SAMPLES / "m1-pilot-2024.jsonl"
        payload = manifest.read_bytes()
        digest, name = manifest.with_suffix(".jsonl.sha256").read_text(encoding="ascii").split()
        self.assertEqual(name, manifest.name)
        self.assertEqual(digest, hashlib.sha256(payload).hexdigest())
        rows = [json.loads(line) for line in payload.splitlines()]
        self.assertEqual([r["seq"] for r in rows], [1, 2])
        self.assertEqual(len({r["project_id"] for r in rows}), 2)
        for row in rows:
            self.assertEqual(row["year"], 2024)
            self.assertEqual(row["http_status"], 200)
            self.assertIs(row["public"], True)
            self.assertIs(row["is_published"], True)
            self.assertEqual(row["visibility"], "visible")

    def test_full_manifest_resume_and_freeze(self):
        checked = []
        starts = {year: list(islice(sampler.candidate_ids(year), 2))
                  for year in sampler.RANGES}
        missing = {ids[0] for ids in starts.values()}
        wrong_year = {ids[1] for ids in starts.values()}

        def metadata(request, *, timeout):
            pid = int(request.full_url.rsplit("/", 1)[-1])
            checked.append(pid)
            if pid in missing:
                raise HTTPError(request.full_url, 404, "Not Found", {}, io.BytesIO())
            year = next((y for y, (lo, hi) in sampler.RANGES.items() if lo <= pid <= hi), 2009)
            if pid in wrong_year:
                year -= 1
            body = dict(id=pid, public=True, is_published=True, visibility="visible",
                        history=dict(created=f"{year}-06-01T00:00:00Z"), project_token="simulated-secret")
            return io.BytesIO(json.dumps(body).encode())

        with TemporaryDirectory() as directory:
            root = Path(directory)
            cases = root / "cases.jsonl"
            ids = list(range(100, 141)) + [next(sampler.candidate_ids(2024))]
            cases.write_text("".join(json.dumps(dict(project_id=pid, tag=sampler.TAGS[i % 4],
                                                     evidence="offline test")) + "\n"
                                     for i, pid in enumerate(ids)), encoding="utf8")
            manifest = root / "m1-1000.jsonl"
            argv = ["sample_manifest.py", "full", "--output-dir", directory, "--hard-cases", str(cases),
                    "--interval", "1", "--slow-ms", "10000", "--max-requests", "25"]
            with (patch.object(sys, "argv", argv), patch.object(sampler, "urlopen", metadata),
                  patch.object(sampler.time, "sleep"), redirect_stdout(io.StringIO())):
                with self.assertRaisesRegex(RuntimeError, "budget reached"):
                    sampler.main()
                self.assertFalse(manifest.exists())
                self.assertEqual(len(checked), 25)
                argv[-1] = "2000"
                sampler.main()
                data = manifest.read_bytes()
                count = len(checked)
                sampler.main()
                self.assertEqual(len(checked), count)
                self.assertEqual(manifest.read_bytes(), data)

            rows = [json.loads(line) for line in data.splitlines()]
            self.assertEqual(len(rows), 1000)
            self.assertEqual(len({r["project_id"] for r in rows}), 1000)
            self.assertTrue({r["project_id"] for r in rows}.isdisjoint(missing | wrong_year))
            self.assertEqual([r["seq"] for r in rows], list(range(1, 1001)))
            self.assertEqual(len(set(checked)), len(checked))
            self.assertEqual(Counter(r["year"] for r in rows if r["group"] == "random"),
                             {y: 160 for y in sampler.RANGES})
            hard = [r for r in rows if r["group"] == "hard_case"]
            self.assertEqual(len(hard), 40)
            self.assertEqual({r["tag"] for r in hard}, set(sampler.TAGS))
            self.assertTrue(all(r["public"] and r["is_published"] and r["visibility"] == "visible" for r in rows))
            self.assertNotIn(b"simulated-secret", data)
            digest = (root / "m1-1000.jsonl.sha256").read_text().split()[0]
            self.assertEqual(digest, hashlib.sha256(data).hexdigest())
            with self.assertRaisesRegex(ValueError, "existing frozen output differs"):
                sampler.freeze(rows[::-1], manifest)


if __name__ == "__main__":
    unittest.main()
