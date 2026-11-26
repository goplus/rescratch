"""Check the committed M1 samples and exercise the generator without network access."""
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
import read_sample_manifest as reader
from read_sample_manifest import read_ids, read_manifest


class ManifestTest(unittest.TestCase):
    def test_frozen_records_supply_all_hard_cases(self):
        cases = sampler.read_cases(sampler.SAMPLES / "m1-1000.jsonl")
        self.assertEqual(Counter(row["tag"] for row in cases), sampler.HARD_CASE_QUOTAS)
        self.assertEqual(len({row["project_id"] for row in cases}), 40)

    def test_missing_proof_is_rejected_even_with_a_valid_checksum(self):
        source = sampler.SAMPLES / "m1-1000.jsonl"
        rows = read_manifest(source)
        case = next(row for row in rows if row["group"] == "hard_case")
        del case["proof"]
        with TemporaryDirectory() as directory:
            manifest = Path(directory) / source.name
            sampler.freeze(rows, manifest)
            with self.assertRaisesRegex(ValueError, "missing raw project SHA-256"):
                sampler.read_cases(manifest)
            candidates = Path(directory) / "cases.jsonl"
            candidates.write_text(json.dumps(case), encoding="utf8")
            with self.assertRaisesRegex(ValueError, "missing raw project SHA-256"):
                sampler.read_cases(candidates)

    def test_hard_cases_require_the_recorded_failure(self):
        when = "2026-11-26T00:00:00+00:00"
        base = dict(raw_sha256="a" * 64, raw_checked_at=when)
        with self.assertRaisesRegex(ValueError, "1.4 binary"):
            reader.verify_case_proof("scratch1", dict(base, format="sb1", header="ScratchV02", writer_version="1.3"))
        with self.assertRaisesRegex(ValueError, "100 distinct"):
            reader.verify_case_proof("many_assets", dict(base, format="sb3-json", references=450, distinct_assets=99))
        checks = [dict(host=h, http=404, at=when)
                  for h in ["assets.scratch.mit.edu"] * 2 + ["cdn.assets.scratch.mit.edu"]]
        proof = dict(base, format="sb3-json", md5ext="b" * 32 + ".wav",
                     reference="/targets/1/sounds/0/md5ext", outcome="missing", checks=checks)
        reader.verify_case_proof("missing_asset", proof)
        checks[-1].update(http=200, md5="b" * 32)
        with self.assertRaisesRegex(ValueError, "does not confirm"):
            reader.verify_case_proof("missing_asset", proof)

    def test_2024_pilot_from_frozen_records_needs_no_network(self):
        with TemporaryDirectory() as directory:
            manifest = Path(directory) / "m1-pilot-2024.jsonl"
            with (patch.object(sys, "argv", ["sample_manifest.py", "pilot", "--output-dir", directory]),
                  patch.object(sampler, "urlopen", side_effect=AssertionError("unexpected network access")),
                  redirect_stdout(io.StringIO())):
                sampler.main()
                sampler.main()
            ids = read_ids(manifest.with_suffix(".txt"))
            rows = read_manifest(manifest)
            self.assertEqual(ids, [1009978203, 974540525])
            self.assertEqual([row["project_id"] for row in rows], ids)
            self.assertEqual([row["candidate_index"] for row in rows], [3, 6])
            self.assertFalse(list(manifest.parent.glob("*.sqlite3")))

    def test_damaged_manifest(self):
        source = sampler.SAMPLES / "m1-1000.jsonl"
        with TemporaryDirectory() as directory:
            manifest = Path(directory) / source.name
            rows = read_manifest(source)
            rows[1]["project_id"] = rows[0]["project_id"]
            sampler.freeze(rows, manifest)
            with self.assertRaisesRegex(ValueError, "duplicate project ID"):
                read_manifest(manifest)
            manifest.write_bytes(source.read_bytes())
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                read_manifest(manifest)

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
            reviewed = sampler.read_cases(sampler.SAMPLES / "m1-1000.jsonl")
            accepted_2024 = next(pid for pid in sampler.candidate_ids(2024)
                                 if pid not in missing and pid not in wrong_year)
            candidates = [dict(reviewed[0], project_id=accepted_2024), *reviewed]
            fields = ("project_id", "tag", "evidence", "proof")
            cases.write_text("".join(json.dumps({k: row[k] for k in fields}) + "\n" for row in candidates),
                             encoding="utf8")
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

            rows = read_manifest(manifest)
            config = root / "m1-project-ids.txt"
            self.assertEqual(read_ids(config), [r["project_id"] for r in rows])
            self.assertEqual(len(rows), 1000)
            self.assertEqual(len({r["project_id"] for r in rows}), 1000)
            self.assertTrue({r["project_id"] for r in rows}.isdisjoint(missing | wrong_year))
            self.assertEqual([r["seq"] for r in rows], list(range(1, 1001)))
            self.assertEqual(len(set(checked)), len(checked))
            self.assertEqual(Counter(r["year"] for r in rows if r["group"] == "random"),
                             {y: 160 for y in sampler.RANGES})
            hard = [r for r in rows if r["group"] == "hard_case"]
            self.assertEqual(len(hard), 40)
            self.assertEqual(Counter(r["tag"] for r in hard),
                             {"scratch1": 4, "scratch2": 12, "many_assets": 20, "missing_asset": 4})
            self.assertTrue(all(r["public"] and r["is_published"] and r["visibility"] == "visible" for r in rows))
            self.assertNotIn(b"simulated-secret", data)
            digest = (root / "m1-1000.jsonl.sha256").read_text().split()[0]
            self.assertEqual(digest, hashlib.sha256(data).hexdigest())
            with self.assertRaisesRegex(ValueError, "existing frozen output differs"):
                sampler.freeze(rows[::-1], manifest)

            # Counts must still be checked when a logically wrong file has a valid digest.
            changed = [dict(r) for r in rows]
            scratch1 = next(r for r in changed if r.get("tag") == "scratch1")
            scratch2 = next(r for r in changed if r.get("tag") == "scratch2")
            scratch1.update(tag="scratch2", evidence=scratch2["evidence"], proof=scratch2["proof"])
            bad_dir = root / "wrong-distribution"
            bad_dir.mkdir()
            bad = bad_dir / manifest.name
            sampler.freeze(changed, bad)
            with self.assertRaisesRegex(ValueError, "sample distribution"):
                read_manifest(bad)

    def test_reject_invalid_runtime_ids(self):
        with TemporaryDirectory() as directory:
            config = Path(directory) / "m1-pilot-2024.txt"
            checksum = config.with_suffix(".sha256")
            for data, error in [(b"7\n7\n", "duplicate"), (b"13\n", "expected 2 lines"),
                                (b"id: 7\n11\n", "one positive numeric")]:
                with self.subTest(error=error):
                    config.write_bytes(data)
                    checksum.write_text(f"{hashlib.sha256(data).hexdigest()}  {config.name}\n", encoding="ascii")
                    with self.assertRaisesRegex(ValueError, error):
                        read_ids(config)
            config.write_bytes(b"11\n13\n")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                read_ids(config)

    def test_id_order_matches_evidence_before_output(self):
        evidence = sampler.SAMPLES / "m1-1000.jsonl"
        with TemporaryDirectory() as directory:
            config = Path(directory) / "m1-project-ids.txt"
            lines = (sampler.SAMPLES.parent / "config" / config.name).read_bytes().splitlines(keepends=True)
            lines[0], lines[1] = lines[1], lines[0]
            sampler.publish_with_checksum(config, b"".join(lines), config.with_suffix(".sha256"))
            argv = ["read_sample_manifest.py", str(config), "--evidence", str(evidence), "--ids"]
            with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as out:
                with self.assertRaisesRegex(ValueError, "IDs or order differ"):
                    reader.main()
                self.assertEqual(out.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
