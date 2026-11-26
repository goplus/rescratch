"""Generate a fixed M1 sample using anonymous Scratch metadata (Python 3.11+)."""
import argparse
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
from itertools import islice
import json
import math
import os
from pathlib import Path
import sqlite3
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from read_sample_manifest import (
    HARD_CASE_QUOTAS, RANGES, candidate_ids, read_ids, read_manifest, verify_case_proof,
)

SAMPLES = Path(__file__).resolve().parents[1] / "samples"


def metadata_fields(meta, pid):
    if not isinstance(meta, dict) or meta.get("id") != pid:
        raise ValueError(f"{pid}: metadata ID mismatch")
    public, published, visibility = (meta.get(k) for k in ("public", "is_published", "visibility"))
    if public is False and published is False and visibility in ("hidden", "notvisible", "private"):
        return {"decision": "not_public"}
    if public is not True or published is not True or visibility != "visible":
        raise ValueError(f"{pid}: unclear visibility fields; candidate pending")
    created = meta["history"]["created"]
    date = datetime.fromisoformat(created)
    if date.tzinfo is None:
        raise ValueError(f"{pid}: missing timezone")
    return dict(decision="public", created=created, year=date.astimezone(timezone.utc).year,
                public=True, is_published=True, visibility="visible")


def retry_seconds(header):
    if not header:
        return 0
    if header.strip().isdigit():
        return int(header)
    return max(0, (parsedate_to_datetime(header) - datetime.now(timezone.utc)).total_seconds())


class MetadataClient:
    def __init__(self, db, interval, budget, slow_ms):
        self.db = db
        db.execute("CREATE TABLE IF NOT EXISTS cooldown (id INTEGER PRIMARY KEY, until REAL NOT NULL)")
        row = db.execute("SELECT until FROM cooldown WHERE id=1").fetchone()
        self.interval, self.budget, self.slow_ms = interval, budget, slow_ms
        self.count = 0
        self.next_request = time.monotonic() + max(0, row[0]-time.time()) if row else 0.0

    def __call__(self, pid):
        for attempt in range(3):
            if self.count >= self.budget:
                raise RuntimeError("request budget reached; resume with the same command")
            time.sleep(max(0, self.next_request - time.monotonic()))
            start = time.monotonic()
            self.next_request = start + self.interval
            self.count += 1
            request = Request(f"https://api.scratch.mit.edu/projects/{pid}", headers={
                "User-Agent": "rescratch-m1-sampler/1 (+https://github.com/goplus/rescratch/issues)"})
            retry = 0
            try:
                with urlopen(request, timeout=20) as response:
                    result = metadata_fields(json.load(response), pid)
                status = 200
            except HTTPError as exc:
                with exc:
                    status = exc.code
                    if status == 404:
                        result = {"decision": "not_found"}
                    elif status == 429 or 500 <= status < 600:
                        retry = retry_seconds(exc.headers.get("Retry-After"))
                    else:
                        raise RuntimeError(f"{pid}: HTTP {status}; candidate pending") from None
            except (URLError, TimeoutError, ConnectionError):
                status = 0
            elapsed = (time.monotonic() - start) * 1000
            checked = datetime.now(timezone.utc).isoformat(timespec="seconds")
            print(f"{checked} {pid} HTTP {status or 'network-error'} {elapsed:.0f} ms", flush=True)
            if status in (200, 404) and self.slow_ms is not None and elapsed > self.slow_ms:
                raise RuntimeError("configured latency threshold exceeded; paused")
            if status in (200, 404):
                return dict(result, http_status=status, checked_at=checked)
            delay = max(retry, 2 ** (attempt + 1))
            self.next_request = max(self.next_request, time.monotonic() + delay)
            with self.db:
                self.db.execute("INSERT OR REPLACE INTO cooldown VALUES (1,?)", (time.time()+delay,))
            if attempt == 2:
                raise RuntimeError(f"{pid}: retry limit reached; candidate pending. "
                                   f"Wait at least {max(retry, 2 ** (attempt + 1)):.0f}s before resuming")


def cached_probe(db, fetch):
    db.execute("CREATE TABLE IF NOT EXISTS checks (id INTEGER PRIMARY KEY, result TEXT NOT NULL)")

    def probe(pid):
        row = db.execute("SELECT result FROM checks WHERE id=?", (pid,)).fetchone()
        if row is None:
            checked = fetch(pid)
            with db:
                db.execute("INSERT OR IGNORE INTO checks VALUES (?,?)", (pid, json.dumps(checked)))
            row = db.execute("SELECT result FROM checks WHERE id=?", (pid,)).fetchone()
        return json.loads(row[0])
    return probe


def read_cases(path):
    if path.name == "m1-1000.jsonl":
        return [row for row in read_manifest(path) if row["group"] == "hard_case"]
    cases = []
    for n, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        if not line.strip():
            continue
        item = json.loads(line)
        if (type(item["project_id"]) is not int or not 0 < item["project_id"] < 2**63
                or item["tag"] not in HARD_CASE_QUOTAS or not isinstance(item["evidence"], str)
                or not item["evidence"].strip()):
            raise ValueError(f"{path}:{n}: invalid project_id, tag or evidence")
        try:
            verify_case_proof(item["tag"], item.get("proof"))
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"{path}:{n}: {exc}") from None
        cases.append(item)
    for tag, quota in HARD_CASE_QUOTAS.items():
        available = len({case["project_id"] for case in cases if case["tag"] == tag})
        if available < quota:
            raise ValueError(f"{tag}: {available} reviewed candidates for {quota} slots")
    return cases


def select(years, quota, cases, probe):
    rows, ids = [], set()

    def add(pid, group, result, **fields):
        ids.add(pid)
        rows.append(dict(seq=len(rows)+1, project_id=pid, group=group,
                         **{k: v for k, v in result.items() if k != "decision"}, **fields))

    for year in years:
        picked = 0
        for n, pid in enumerate(candidate_ids(year), 1):
            if pid in ids:
                continue
            result = probe(pid)
            if result["decision"] != "public" or result["year"] != year:
                continue
            add(pid, "random", result, candidate_index=n)
            picked += 1
            if picked == quota:
                break
        if picked != quota:
            raise ValueError(f"{year}: insufficient eligible candidates")
    if cases is not None:
        def try_case(case):
            pid = case["project_id"]
            if pid in ids:
                return False
            result = probe(pid)
            if result["decision"] != "public":
                return False
            add(pid, "hard_case", result, tag=case["tag"], evidence=case["evidence"], proof=case["proof"])
            return True

        for tag, target in HARD_CASE_QUOTAS.items():
            picked = 0
            for case in cases:
                if case["tag"] == tag and try_case(case):
                    picked += 1
                    if picked == target:
                        break
            if picked != target:
                raise ValueError(f"{tag}: {picked}/{target} eligible after public checks and deduplication")
    return rows


def publish(path, data):
    # A complete file becomes visible in one operation. Never replace a frozen list.
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(data)
        temp_path = Path(tmp.name)
    try:
        try:
            os.link(temp_path, path)
        except FileExistsError:
            if path.read_bytes() != data:
                raise ValueError(f"existing frozen output differs: {path}")
    finally:
        temp_path.unlink()


def publish_with_checksum(path, data, checksum_path):
    checksum = hashlib.sha256(data).hexdigest()
    publish(path, data)
    publish(checksum_path, f"{checksum}  {path.name}\n".encode())


def freeze(rows, path):
    data = "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in rows).encode()
    publish_with_checksum(path, data, Path(str(path) + ".sha256"))


def write_config(evidence, config):
    ids = [row["project_id"] for row in read_manifest(evidence)]
    config.parent.mkdir(parents=True, exist_ok=True)
    data = "".join(f"{pid}\n" for pid in ids).encode("ascii")
    publish_with_checksum(config, data, config.with_suffix(".sha256"))
    if read_ids(config) != ids:
        raise ValueError("ID file and evidence disagree")
    print(f"{len(ids)} verified project IDs -> {config}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["pilot", "full"])
    parser.add_argument("--output-dir", type=Path, help="put config and evidence together in this directory")
    frozen_manifest = SAMPLES / "m1-1000.jsonl"
    parser.add_argument("--hard-cases", type=Path, default=frozen_manifest,
                        help="reviewed candidates in JSONL (defaults to the frozen M1 hard cases)")
    parser.add_argument("--interval", type=float, help="minimum seconds between requests")
    parser.add_argument("--slow-ms", type=float, help="pause threshold from the metadata baseline")
    parser.add_argument("--max-requests", type=int, help="request budget for this invocation")
    args = parser.parse_args()
    full = args.mode == "full"
    name = "m1-1000" if full else "m1-pilot-2024"
    evidence_dir = args.output_dir or SAMPLES
    path = evidence_dir / (name+".jsonl")
    config_dir = args.output_dir or SAMPLES.parent / "config"
    config = config_dir / ("m1-project-ids.txt" if full else "m1-pilot-2024.txt")
    if Path(str(path)+".sha256").exists():
        write_config(path, config)
        print("HTTP requests: 0")
        return
    if config.exists() or config.with_suffix(".sha256").exists():
        raise ValueError(f"existing ID configuration without verified sampling evidence: {config}")
    limits = (args.interval, args.slow_ms, args.max_requests)
    if not full and all(limit is None for limit in limits):
        rows = (r for r in read_manifest(frozen_manifest) if r["group"] == "random" and r["year"] == 2024)
        pilot = [dict(row, seq=i) for i, row in enumerate(islice(rows, 2), 1)]
        evidence_dir.mkdir(parents=True, exist_ok=True)
        freeze(pilot, path)
        write_config(path, config)
        print("HTTP requests: 0")
        return
    if full and None in limits:
        parser.error("new full sampling requires --interval, --slow-ms and --max-requests")
    interval = 2.0 if args.interval is None else args.interval
    budget = 12 if args.max_requests is None else args.max_requests
    if (not math.isfinite(interval) or interval <= 0 or budget < 1 or
            (args.slow_ms is not None and (not math.isfinite(args.slow_ms) or args.slow_ms <= 0))):
        parser.error("limits must be finite and positive")
    cases = read_cases(args.hard_cases) if full else None
    evidence_dir.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(evidence_dir / ("."+name+".sqlite3"))
    fetch = MetadataClient(db, interval, budget, args.slow_ms)
    try:
        rows = select(list(RANGES) if full else [2024], 160 if full else 2, cases, cached_probe(db, fetch))
        freeze(rows, path)
    finally:
        db.close()
        print(f"HTTP requests this run: {fetch.count}")
    write_config(path, config)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError, OSError, KeyError) as exc:
        sys.exit(str(exc))
