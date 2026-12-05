#!/usr/bin/env python3
"""Benchmark harness: runs the evaluation scenarios in Docker and records results.

For every scenario and repetition this script

1. brings up a fresh Docker Compose topology (N seeder containers on a
   bridge network, each with an upload cap),
2. waits until every seeder reports that it is serving the test file,
3. runs one or more downloader containers to completion,
4. reads the timings from the downloader's JSON-lines event log,
5. independently re-hashes the downloaded file on the host and compares it
   with the source file,
6. appends one row per downloader to ``bench/results.csv`` and tears the
   topology down.

Scenarios (see README, "Evaluation"):

    E1_speedup        1 / 2 / 4 seeders
    E2_loss           4 seeders with 0% / 1% / 5% packet loss on every peer
    E3_corrupt        4 seeders, one corrupting 20% of the chunks it serves
    E4_kill           4 seeders, one crashing about halfway through
    E5_swarm          1 seeder, 3 downloaders started together (they trade chunks)
    E5_client_server  the same, but each downloader may use only one source,
                      which reproduces plain client-server downloading
    E6_discovery      time from start to first peer discovered (taken from
                      the E1 logs; no extra containers)

Why an upload cap: links on a Docker bridge are effectively infinitely fast,
so one seeder alone could saturate the downloader and more seeders would
show no gain. Capping every peer's uplink makes the uplink the bottleneck,
as it is for a real file server.

Usage:
    python bench/run_bench.py                     # everything, 3 runs each
    python bench/run_bench.py --scenarios E1,E4   # a subset
    python bench/run_bench.py --runs 1 --size-mb 50

Only the standard library is used. Requires Docker with the Compose plugin.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
COMPOSE_FILE = REPO / "docker" / "docker-compose.yml"
DATA_DIR = REPO / "bench" / "data"
OUT_DIR = REPO / "bench" / "out"
RESULTS = REPO / "bench" / "results.csv"
TIMELINE = REPO / "bench" / "timeline_kill.jsonl"
TEST_FILE = "testfile.bin"
# A separate Compose project name keeps benchmark containers apart from a
# demo topology the user may have running from the same compose file.
PROJECT = "lanfd-bench"
FIELDS = ["scenario", "seeders", "loss_pct", "run", "seconds", "mb_per_s", "bad_chunks", "verified"]
MIB = 1024 * 1024


@dataclass(frozen=True)
class Scenario:
    """One point of the evaluation.

    ``seeders`` counts healthy seeders only; faulty ones are listed
    separately. The ``seeders`` column of the CSV is the total.
    """

    name: str
    seeders: int
    loss_pct: int = 0
    bad_seeders: int = 0
    dying_seeders: int = 0
    downloaders: int = 1
    downloader_args: tuple[str, ...] = ()

    @property
    def total_seeders(self) -> int:
        """Healthy plus faulty seeders."""
        return self.seeders + self.bad_seeders + self.dying_seeders

    @property
    def label(self) -> str:
        """Short description used in progress output."""
        return f"{self.name} seeders={self.total_seeders} loss={self.loss_pct}%"


SCENARIOS: dict[str, list[Scenario]] = {
    "E1": [Scenario("E1_speedup", seeders=n) for n in (1, 2, 4)],
    "E2": [Scenario("E2_loss", seeders=4, loss_pct=loss) for loss in (0, 1, 5)],
    "E3": [Scenario("E3_corrupt", seeders=3, bad_seeders=1)],
    "E4": [Scenario("E4_kill", seeders=3, dying_seeders=1)],
    "E5": [
        Scenario("E5_swarm", seeders=1, downloaders=3),
        # --max-peers 1 limits each downloader to its single best source,
        # which is always the seeder: the classic client-server pattern.
        Scenario("E5_client_server", seeders=1, downloaders=3, downloader_args=("--max-peers", "1")),
    ],
}


# ---------------------------------------------------------------------------
# Docker plumbing
# ---------------------------------------------------------------------------

def compose(args: list[str], env: dict[str, str], **kwargs) -> subprocess.CompletedProcess:
    """Run ``docker compose`` for the benchmark project with the given environment."""
    cmd = ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE), *args]
    return subprocess.run(cmd, env={**os.environ, **env}, **kwargs)


def tear_down(env: dict[str, str]) -> None:
    """Remove every container (in all profiles) and the network of the benchmark project."""
    # -t 2: peers handle SIGTERM promptly; do not wait the default 10 s for
    # containers that are being discarded anyway.
    compose(["--profile", "*", "down", "--remove-orphans", "-t", "2"], env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def sha256_file(path: Path) -> str:
    """SHA-256 of a file as hex, read in 1 MiB blocks so a large file never has to fit in memory."""
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while block := fh.read(MIB):
            digest.update(block)
    return digest.hexdigest()


def ensure_test_file(size_mb: int) -> str:
    """Create ``bench/data/testfile.bin`` with random content if needed; return its SHA-256.

    Random bytes are incompressible and make every chunk unique, so a
    misplaced or substituted chunk cannot go unnoticed.
    """
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / TEST_FILE
    if not path.exists() or path.stat().st_size != size_mb * MIB:
        print(f"Generating {size_mb} MB test file ...", flush=True)
        with open(path, "wb") as fh:
            for _ in range(size_mb):
                fh.write(os.urandom(MIB))
    return sha256_file(path)


def read_events(path: Path) -> list[dict]:
    """Load a JSON-lines event log, skipping lines that do not parse."""
    events = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                pass  # a killed container can leave a truncated last line
    return events


def wait_for_seeders(log_dir: Path, expected: int, timeout: float = 120.0) -> None:
    """Block until ``expected`` containers have logged a ``seeding`` event.

    A seeder hashes the whole test file before it can serve. Starting the
    clock before all of them are ready would charge that preparation time
    to the download and understate the multi-seeder speedup.
    """
    deadline = time.monotonic() + timeout
    ready = 0
    while time.monotonic() < deadline:
        ready = 0
        for log in log_dir.glob("*.jsonl"):
            if any(e.get("event") == "seeding" for e in read_events(log)):
                ready += 1
        if ready >= expected:
            return
        time.sleep(0.25)
    raise RuntimeError(f"only {ready}/{expected} seeders became ready within {timeout:.0f} s")


# ---------------------------------------------------------------------------
# One run
# ---------------------------------------------------------------------------

def run_once(scn: Scenario, run_no: int, source_hash: str, upload_limit: str, keep: bool,
             size_mb: int) -> list[dict]:
    """Execute one repetition of a scenario and return its CSV rows."""
    run_dir = OUT_DIR / f"{scn.name}_s{scn.total_seeders}_l{scn.loss_pct}" / f"run{run_no}"
    shutil.rmtree(run_dir, ignore_errors=True)
    (run_dir / "logs").mkdir(parents=True)
    env = {
        "LANFD_DATA": str(DATA_DIR),
        "LANFD_OUT": str(run_dir),
        "LANFD_UPLOAD_LIMIT": upload_limit,
        "LANFD_LOSS_PCT": str(scn.loss_pct),
        # The dying seeder should fail about halfway through the download.
        # With 1 MiB chunks the file has size_mb chunks, each seeder supplies
        # an equal share, so half of one share is size / (2 * seeders). For
        # the default 200 MB and 4 seeders that is 25 chunks.
        "LANFD_DIE_AFTER": str(max(1, size_mb // (2 * scn.total_seeders))),
    }
    tear_down(env)  # in case an earlier run was interrupted

    rows: list[dict] = []
    try:
        up = ["up", "-d", "--scale", f"seeder={scn.seeders}"]
        profiles: list[str] = []
        if scn.bad_seeders:
            profiles += ["--profile", "corrupt"]
            up += ["--scale", f"badseeder={scn.bad_seeders}"]
        if scn.dying_seeders:
            profiles += ["--profile", "kill"]
            up += ["--scale", f"dyingseeder={scn.dying_seeders}"]
        compose([*profiles, *up], env, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_for_seeders(run_dir / "logs", scn.total_seeders)

        # Start all downloaders as close together as possible. Each gets its
        # own log directory and output directory so results can be matched up.
        procs = []
        for k in range(1, scn.downloaders + 1):
            cmd = [
                "run", "--rm", "-T", "-e", f"LANFD_LOG_DIR=/out/logs/dl{k}", "downloader",
                "get", TEST_FILE, "--out", f"/out/files/dl{k}", "--exit-when-done",
                "--upload-limit", upload_limit, *scn.downloader_args,
            ]
            procs.append(subprocess.Popen(
                ["docker", "compose", "-p", PROJECT, "-f", str(COMPOSE_FILE), *cmd],
                env={**os.environ, **env}, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
            ))
        for k, proc in enumerate(procs, start=1):
            try:
                _, stderr = proc.communicate(timeout=600)
            except subprocess.TimeoutExpired:
                proc.kill()
                stderr = "timed out"
            rows.append(collect_row(scn, run_no, k, run_dir, source_hash, proc.returncode, stderr))

        if scn.name == "E4_kill" and run_no == 1:
            # Keep one event log under version control so the kill-peer
            # timeline chart can be regenerated without re-running Docker.
            logs = list((run_dir / "logs" / "dl1").glob("*.jsonl"))
            if logs:
                shutil.copyfile(logs[0], TIMELINE)
    finally:
        tear_down(env)
        if not keep:
            shutil.rmtree(run_dir / "files", ignore_errors=True)  # logs are kept, payloads are not
    return rows


def collect_row(scn: Scenario, run_no: int, k: int, run_dir: Path, source_hash: str,
                returncode: int | None, stderr: str) -> dict:
    """Turn one downloader's log and output file into a CSV row."""
    row = {"scenario": scn.name, "seeders": scn.total_seeders, "loss_pct": scn.loss_pct, "run": run_no,
           "seconds": "", "mb_per_s": "", "bad_chunks": "", "verified": "fail"}
    logs = list((run_dir / "logs" / f"dl{k}").glob("*.jsonl"))
    done = None
    if logs:
        done = next((e for e in read_events(logs[0]) if e.get("event") == "download_complete"), None)
    if done is None or returncode != 0:
        print(f"    downloader {k} FAILED (exit {returncode}): {stderr.strip()[-300:]}", flush=True)
        return row
    row.update(seconds=f"{done['seconds']:.3f}", mb_per_s=f"{done['mb_per_s']:.2f}",
               bad_chunks=done["bad_chunks"])
    # Independent check: the peer says it verified the file, but the
    # benchmark re-hashes the bytes on disk and compares with the source.
    output = run_dir / "files" / f"dl{k}" / TEST_FILE
    if output.exists() and sha256_file(output) == source_hash:
        row["verified"] = "pass"
    return row


def discovery_rows(scn: Scenario, run_no: int) -> list[dict]:
    """E6: discovery latency of the downloader in an already completed E1 run."""
    run_dir = OUT_DIR / f"{scn.name}_s{scn.total_seeders}_l{scn.loss_pct}" / f"run{run_no}"
    rows = []
    for log in (run_dir / "logs" / "dl1").glob("*.jsonl"):
        first = next((e for e in read_events(log) if e.get("event") == "peer_discovered"), None)
        if first is not None:
            rows.append({"scenario": "E6_discovery", "seeders": scn.total_seeders, "loss_pct": scn.loss_pct,
                         "run": run_no, "seconds": f"{first['elapsed']:.4f}", "mb_per_s": "",
                         "bad_chunks": "", "verified": "pass"})
    return rows


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------

def append_rows(rows: list[dict]) -> None:
    """Append rows to results.csv, writing the header first if the file is new."""
    new_file = not RESULTS.exists()
    with open(RESULTS, "a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=FIELDS)
        if new_file:
            writer.writeheader()
        writer.writerows(rows)


def print_summary(rows: list[dict]) -> None:
    """Print the median time per configuration, and the E1 speedup."""
    groups: dict[tuple, list[float]] = {}
    for row in rows:
        if row["seconds"] != "":
            groups.setdefault((row["scenario"], row["seeders"], row["loss_pct"]), []).append(float(row["seconds"]))
    print("\nMedian seconds per configuration:")
    for (name, seeders, loss), values in sorted(groups.items()):
        print(f"  {name:<18} seeders={seeders} loss={loss}%  {statistics.median(values):8.3f} s  (n={len(values)})")
    one, four = groups.get(("E1_speedup", 1, 0)), groups.get(("E1_speedup", 4, 0))
    if one and four:
        print(f"\nSpeedup, 4 seeders vs 1: {statistics.median(one) / statistics.median(four):.2f}x")
    failed = [r for r in rows if r["verified"] != "pass"]
    print(f"Verification: {len(rows) - len(failed)}/{len(rows)} rows passed")


def main() -> int:
    """Parse arguments, run the selected scenarios, then write and summarise the results."""
    parser = argparse.ArgumentParser(description="Run the LAN File Drop evaluation scenarios in Docker.")
    parser.add_argument("--scenarios", default="E1,E2,E3,E4,E5",
                        help="comma-separated subset of E1,E2,E3,E4,E5 (E6 is derived from E1)")
    parser.add_argument("--runs", type=int, default=3, help="repetitions per data point (default 3)")
    parser.add_argument("--size-mb", type=int, default=200, help="test file size in MB (default 200)")
    parser.add_argument("--upload-limit", default="10MB", help="per-peer upload cap (default 10MB)")
    parser.add_argument("--fresh", action="store_true", help="delete results.csv before starting")
    parser.add_argument("--keep", action="store_true", help="keep downloaded files under bench/out")
    args = parser.parse_args()

    selected = [name.strip().upper() for name in args.scenarios.split(",") if name.strip()]
    unknown = [name for name in selected if name not in SCENARIOS]
    if unknown:
        parser.error(f"unknown scenario(s): {', '.join(unknown)}")
    if shutil.which("docker") is None:
        print("docker not found on PATH", file=sys.stderr)
        return 1

    source_hash = ensure_test_file(args.size_mb)
    if args.fresh and RESULTS.exists():
        RESULTS.unlink()

    print("Building image ...", flush=True)
    build_env = {"LANFD_DATA": str(DATA_DIR), "LANFD_OUT": str(OUT_DIR / "build")}
    compose(["build", "seeder"], build_env, check=True, stdout=subprocess.DEVNULL)

    all_rows: list[dict] = []
    for group in selected:
        for scn in SCENARIOS[group]:
            for run_no in range(1, args.runs + 1):
                print(f"[{scn.label}] run {run_no}/{args.runs}", flush=True)
                rows = run_once(scn, run_no, source_hash, args.upload_limit, args.keep, args.size_mb)
                if scn.name == "E1_speedup":
                    rows += discovery_rows(scn, run_no)
                for row in rows:
                    if row["scenario"] != "E6_discovery":
                        print(f"    {row['seconds'] or '-':>8} s  {row['mb_per_s'] or '-':>6} MB/s  "
                              f"bad={row['bad_chunks']}  {row['verified']}", flush=True)
                append_rows(rows)
                all_rows += rows

    print_summary(all_rows)
    print(f"\nResults appended to {RESULTS.relative_to(REPO)}; charts: python bench/plot.py")
    return 0 if all(r["verified"] == "pass" for r in all_rows) else 1


if __name__ == "__main__":
    sys.exit(main())
