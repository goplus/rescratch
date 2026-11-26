"""Check a PR #10 ID file against its SHA-256. Optionally check sampling evidence."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
from itertools import islice
import json
from pathlib import Path
from random import Random
import re
import sys

RANGES = {
    2016: (108453927, 112865537), 2018: (199609402, 250424761),
    2020: (382035329, 415155070), 2022: (635180234, 778801136),
    2024: (961105214, 1016537984), 2026: (1378390044, 1442982255),
}
HARD_CASE_QUOTAS = {"scratch1": 4, "scratch2": 12, "many_assets": 20, "missing_asset": 4}


def candidate_ids(year):
    low, high = RANGES[year]
    rng = Random(year)
    seen = set()
    while len(seen) < high - low + 1:
        pid = rng.randint(low, high)
        if pid not in seen:
            seen.add(pid)
            yield pid


def verify_draws(rows, year):
    low, high = RANGES[year]
    candidates = candidate_ids(year)
    previous = 0
    for row in rows:
        if row["group"] != "random" or row["year"] != year:
            continue
        index = row.get("candidate_index")
        if type(index) is not int or not previous < index <= high-low+1:
            raise ValueError(f"{year}: invalid candidate_index")
        expected = next(islice(candidates, index-previous-1, None))
        if row["project_id"] != expected:
            raise ValueError(f"{year}: project ID differs from random draw {index}")
        previous = index


def utc_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("expected an ISO timestamp")
    date = datetime.fromisoformat(value)
    if date.tzinfo is None:
        raise ValueError("timestamp has no timezone")
    return date.astimezone(timezone.utc)


def verify_case_proof(tag, proof):
    if not isinstance(proof, dict) or not re.fullmatch(r"[0-9a-f]{64}", proof.get("raw_sha256", "")):
        raise ValueError("missing raw project SHA-256")
    utc_timestamp(proof["raw_checked_at"])
    file_format = proof["format"]
    if tag in ("many_assets", "missing_asset") and file_format not in ("sb2-json", "sb2-zip", "sb3-json", "sb3-zip"):
        raise ValueError("expected an SB2 or SB3 asset manifest")
    if tag == "scratch1":
        writer = proof.get("writer_version")
        if (file_format != "sb1" or proof.get("header") != "ScratchV02"
                or not isinstance(writer, str) or not re.fullmatch(r"1\.4(?:\s+.+)?", writer)):
            raise ValueError("expected a Scratch 1.4 binary and writer version")
    elif tag == "scratch2":
        if file_format not in ("sb2-json", "sb2-zip"):
            raise ValueError("expected a Scratch 2 project")
    elif tag == "many_assets":
        distinct, total = proof["distinct_assets"], proof["references"]
        if type(distinct) is not int or type(total) is not int or not 100 <= distinct <= total:
            raise ValueError("expected at least 100 distinct asset filenames")
    elif tag == "missing_asset":
        asset, checks = proof["md5ext"], proof["checks"]
        reference = proof.get("reference")
        if (not re.fullmatch(r"[0-9a-f]{32}\.[a-z0-9]+", asset)
                or not isinstance(reference, str) or not reference.startswith("/")):
            raise ValueError("missing project asset reference")
        if [c["host"] for c in checks] != ["assets.scratch.mit.edu"] * 2 + ["cdn.assets.scratch.mit.edu"]:
            raise ValueError("expected primary, retry and backup CDN checks")
        times = [utc_timestamp(c["at"]) for c in checks]
        if times != sorted(times):
            raise ValueError("asset checks out of order")
        for check in checks:
            if proof["outcome"] == "missing" and check["http"] == 404:
                continue
            if (proof["outcome"] == "bad-hash" and check["http"] == 200
                    and re.fullmatch(r"[0-9a-f]{32}", check.get("md5", "")) and check["md5"] != asset[:32]):
                continue
            raise ValueError("asset check does not confirm the recorded failure")


def checked_bytes(path, checksum_path):
    data = path.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    if checksum_path.read_text(encoding="ascii").split() != [digest, path.name]:
        raise ValueError(f"{path.name}: SHA-256 or checksum filename mismatch")
    return data


def read_ids(path):
    sizes = {"m1-pilot-2024.txt": 2, "m1-project-ids.txt": 1000}
    if path.name not in sizes:
        raise ValueError("expected m1-project-ids.txt or m1-pilot-2024.txt")
    lines = checked_bytes(path, path.with_suffix(".sha256")).splitlines()
    if len(lines) != sizes[path.name]:
        raise ValueError(f"{path.name}: expected {sizes[path.name]} lines, found {len(lines)}")
    ids = []
    for line in lines:
        if not line.isdigit() or line.startswith(b"0") or len(line) > 19 or int(line) >= 2**63:
            raise ValueError(f"{path.name}: expected one positive numeric project ID per line")
        ids.append(int(line))
    if len(set(ids)) != len(ids):
        raise ValueError(f"{path.name}: duplicate project ID")
    return ids


def read_manifest(path):
    if path.name == "m1-pilot-2024.jsonl":
        year_counts, case_counts = {2024: 2}, {}
    elif path.name == "m1-1000.jsonl":
        year_counts, case_counts = dict.fromkeys(RANGES, 160), HARD_CASE_QUOTAS
    else:
        raise ValueError("expected m1-pilot-2024.jsonl or m1-1000.jsonl")

    data = checked_bytes(path, Path(str(path) + ".sha256"))

    rows, seen = [], set()
    years, tags = Counter(), Counter()
    for seq, line in enumerate(data.decode("utf8").splitlines(), 1):
        try:
            row = json.loads(line)
            if not isinstance(row, dict):
                raise ValueError("expected a JSON object")
            pid = row["project_id"]
            if type(pid) is not int or not 0 < pid < 2**63 or pid in seen:
                raise ValueError("invalid or duplicate project ID")
            if type(row["seq"]) is not int or row["seq"] != seq:
                raise ValueError("unexpected row number")
            if (row["http_status"] != 200 or row["public"] is not True
                    or row["is_published"] is not True or row["visibility"] != "visible"):
                raise ValueError("missing public confirmation")
            created = utc_timestamp(row["created"])
            if type(row["year"]) is not int or row["year"] != created.year or created > utc_timestamp(row["checked_at"]):
                raise ValueError("inconsistent observation or creation date")
            if row["group"] == "random":
                low, high = RANGES.get(created.year, (0, 0))
                if not low <= pid <= high:
                    raise ValueError("ID outside its year's sampling range")
                years[created.year] += 1
            elif row["group"] == "hard_case":
                if row["tag"] not in case_counts or not isinstance(row["evidence"], str) or not row["evidence"].strip():
                    raise ValueError("unknown hard case or missing evidence")
                if "proof" in row:
                    verify_case_proof(row["tag"], row["proof"])
                tags[row["tag"]] += 1
            else:
                raise ValueError("unknown sample group")
        except (KeyError, ValueError, TypeError) as exc:
            raise ValueError(f"{path.name} line {seq}: {exc}") from None
        seen.add(pid)
        rows.append(row)

    if years != year_counts or tags != case_counts:
        raise ValueError(f"{path.name}: unexpected sample distribution: {dict(years)}, {dict(tags)}")
    for year in year_counts:
        verify_draws(rows, year)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="one numeric project ID per line")
    parser.add_argument("--evidence", type=Path, help="also compare the per-project records and their distribution")
    parser.add_argument("--ids", action="store_true", help="print only the validated IDs")
    args = parser.parse_args()
    ids = read_ids(args.config)
    rows = []
    if args.evidence:
        rows = read_manifest(args.evidence)
        if [row["project_id"] for row in rows] != ids:
            raise ValueError("project IDs or order differ between config and sampling evidence")
    if args.ids:
        for pid in ids:
            print(pid)
    else:
        print(f"{args.config.name}: SHA-256 OK, {len(ids)} unique projects")
        for group in ("random", "hard_case"):
            counts = Counter(r["year"] if group == "random" else r["tag"] for r in rows if r["group"] == group)
            if counts:
                print(group, " ".join(f"{key}={value}" for key, value in sorted(counts.items())))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError) as error:
        sys.exit(str(error))
