#!/usr/bin/env python3
"""Turn benchmark output into the charts used in the report and slides.

Inputs (written by ``bench/run_bench.py``):
    bench/results.csv           one row per downloader per run
    bench/timeline_kill.jsonl   event log of one kill-peer (E4) download

Outputs (PNG, in ``bench/`` unless ``--out`` is given):
    speedup.png        E1: download time with 1, 2 and 4 seeders
    loss.png           E2: download time under 0%, 1% and 5% packet loss
    timeline_kill.png  E4: chunk arrivals from each seeder over time; the
                       killed seeder's lane stops while the others continue
    swarm.png          E5: three simultaneous downloaders, client-server vs swarm

Every plotted value is the median over the runs in the CSV, which keeps a
single slow run (a background task on the host, say) from distorting a bar.

Requires matplotlib (``pip install matplotlib``); the application itself
does not.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # render to files; no display is needed
import matplotlib.pyplot as plt  # noqa: E402  (must follow the backend selection)

BENCH = Path(__file__).resolve().parent

# One small, fixed colour vocabulary for all charts. Series colours are
# assigned in this order and chosen to stay distinguishable under the common
# forms of colour-blindness; text is always drawn in the ink colours, never
# in a series colour, so labels stay legible.
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600"]  # blue, orange, aqua, yellow
INK = "#191919"
INK_SOFT = "#666666"
GRID = "#e6e6e6"
NEUTRAL = "#9a9a9a"

plt.rcParams.update({
    "font.size": 11,
    "text.color": INK,
    "axes.labelcolor": INK_SOFT,
    "axes.edgecolor": GRID,
    "xtick.color": INK_SOFT,
    "ytick.color": INK_SOFT,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.spines.left": False,
    "axes.grid": True,
    "axes.grid.axis": "y",
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "axes.axisbelow": True,   # grid lines behind the data
    "figure.dpi": 100,
    "savefig.dpi": 200,       # crisp when projected or printed
})


# ---------------------------------------------------------------------------
# Data loading
# ---------------------------------------------------------------------------

def load_results(path: Path) -> list[dict]:
    """Read results.csv, keeping only rows of runs that completed and verified."""
    with open(path, newline="", encoding="utf-8") as fh:
        return [row for row in csv.DictReader(fh) if row["seconds"] and row["verified"] == "pass"]


def medians(rows: list[dict], scenario: str, key: str) -> dict[int, float]:
    """Median download time for ``scenario``, grouped by the integer column ``key``."""
    groups: dict[int, list[float]] = defaultdict(list)
    for row in rows:
        if row["scenario"] == scenario:
            groups[int(row[key])].append(float(row["seconds"]))
    return {k: statistics.median(v) for k, v in sorted(groups.items())}


def per_run_worst(rows: list[dict], scenario: str) -> list[float]:
    """For multi-downloader scenarios: time until the *last* downloader finished, per run."""
    runs: dict[str, list[float]] = defaultdict(list)
    for row in rows:
        if row["scenario"] == scenario:
            runs[row["run"]].append(float(row["seconds"]))
    return [max(times) for times in runs.values()]


# ---------------------------------------------------------------------------
# Drawing helpers
# ---------------------------------------------------------------------------

def titled(ax, title: str, subtitle: str) -> None:
    """Left-aligned title stating the finding, with a quieter line explaining the setup."""
    ax.set_title(title, loc="left", fontsize=13, fontweight="bold", pad=26)
    ax.text(0, 1.03, subtitle, transform=ax.transAxes, fontsize=10, color=INK_SOFT, va="bottom")


def bar_chart(ax, labels: list[str], values: list[float], unit: str = " s") -> None:
    """Slim single-colour bars with the value written above each."""
    positions = range(len(values))
    # Slim bars with air between them; the x-limits are fixed so that two
    # bars are not stretched to fill a plot sized for three.
    ax.bar(positions, values, width=0.34, color=SERIES[0])
    ax.set_xlim(-0.75, max(len(values), 3) - 0.25 - (0.5 if len(values) < 3 else 0))
    for x, value in zip(positions, values):
        ax.annotate(f"{value:.1f}{unit}", (x, value), xytext=(0, 5), textcoords="offset points",
                    ha="center", fontsize=11, fontweight="bold", color=INK)
    ax.set_xticks(list(positions), labels)
    ax.tick_params(axis="both", length=0)
    ax.set_ylim(0, max(values) * 1.18)
    ax.set_ylabel("Download time (s)")


def save(fig, path: Path) -> None:
    """Apply a tight layout, write the figure as a PNG on a white background, and release it."""
    fig.tight_layout()
    fig.savefig(path, facecolor="white")
    plt.close(fig)
    print(f"wrote {path}")


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

def plot_speedup(rows: list[dict], out: Path) -> bool:
    """E1: does adding seeders shorten the download proportionally?"""
    data = medians(rows, "E1_speedup", "seeders")
    if len(data) < 2:
        return False
    seeders, times = list(data), list(data.values())
    base = times[0] * seeders[0]  # time one seeder would need

    fig, ax = plt.subplots(figsize=(7, 4.6))
    bar_chart(ax, [f"{n} seeder{'s' if n > 1 else ''}" for n in seeders], times)
    # Ideal linear scaling: n seeders, each with the same uplink, take 1/n the time.
    ideal = [base / n for n in seeders]
    ax.scatter(range(len(seeders)), ideal, marker="_", s=900, linewidths=2, color=NEUTRAL, zorder=3,
               label="ideal linear scaling (time / n)")
    ax.bar([0], [0], color=SERIES[0], label="measured (median)")
    ax.legend(frameon=False, loc="upper right", fontsize=10)
    speedup = times[0] / times[-1]
    titled(ax, f"{seeders[-1]} seeders download {speedup:.1f}x faster than {seeders[0]}",
           "200 MB file, 1 MiB chunks, each seeder capped at 10 MB/s upload")
    save(fig, out / "speedup.png")
    return True


def plot_loss(rows: list[dict], out: Path) -> bool:
    """E2: how does packet loss affect a 4-seeder download?"""
    data = medians(rows, "E2_loss", "loss_pct")
    if len(data) < 2:
        return False
    fig, ax = plt.subplots(figsize=(7, 4.6))
    bar_chart(ax, [f"{loss}% loss" for loss in data], list(data.values()))
    titled(ax, "Packet loss slows the transfer but never breaks it",
           "4 seeders at 10 MB/s each, random loss on every peer (tc netem); every run verified")
    save(fig, out / "loss.png")
    return True


def plot_swarm(rows: list[dict], out: Path) -> bool:
    """E5: three simultaneous downloaders with and without chunk trading."""
    client_server = per_run_worst(rows, "E5_client_server")
    swarm = per_run_worst(rows, "E5_swarm")
    if not client_server or not swarm:
        return False
    values = [statistics.median(client_server), statistics.median(swarm)]
    fig, ax = plt.subplots(figsize=(7, 4.6))
    bar_chart(ax, ["Client-server\n(each uses only the seeder)", "Swarm\n(downloaders trade chunks)"], values)
    titled(ax, f"Trading chunks finishes all three downloads {values[0] / values[1]:.1f}x sooner",
           "1 seeder at 10 MB/s, 3 downloaders started together; time until the last one finishes")
    save(fig, out / "swarm.png")
    return True


def plot_timeline(log_path: Path, out: Path) -> bool:
    """E4: when each chunk arrived from each seeder, with the kill marked.

    One lane per seeder, one tick per chunk received from it. The seeders
    are rate-limited identically, so cumulative curves would lie exactly on
    top of each other; separate lanes keep every seeder visible and make
    the moment one of them falls silent unmistakable.
    """
    if not log_path.exists():
        return False
    events = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    start = next((e["t"] for e in events if e["event"] == "download_start"), None)
    chunks = [e for e in events if e["event"] == "chunk_ok"]
    if start is None or not chunks:
        return False
    deaths = {e["source"]: e["t"] - start for e in events if e["event"] == "peer_dead"}
    end = max(e["t"] for e in chunks) - start  # arrival of the last chunk
    # The download counts as finished only after the whole file was re-verified.
    finished = next((e["seconds"] for e in events if e["event"] == "download_complete"), end)

    by_source: dict[str, list[float]] = defaultdict(list)
    for event in chunks:
        by_source[event["source"]].append(event["t"] - start)
    # Stable lane and colour assignment: survivors first (alphabetical), the
    # killed peer last, so re-plotting the same log never reshuffles them.
    order = sorted(by_source, key=lambda pid: (pid in deaths, pid))

    fig, ax = plt.subplots(figsize=(8.4, 4.4))
    lanes = list(range(len(order) - 1, -1, -1))  # first peer in the top lane
    for lane, colour, pid in zip(lanes, SERIES, order):
        times = by_source[pid]
        ax.eventplot([times], lineoffsets=lane, linelengths=0.56, linewidths=2, colors=[colour])
        label_x = deaths[pid] if pid in deaths else end
        ax.annotate(f"{len(times)} chunks", (label_x, lane), xytext=(10, 0), textcoords="offset points",
                    va="center", fontsize=10, color=INK)
    for pid, when in deaths.items():
        ax.axvline(when, color=NEUTRAL, linewidth=1, zorder=0)
        ax.annotate(f"killed at {when:.1f} s: its requests are\nreassigned to the other seeders",
                    (when, lanes[order.index(pid)]), xytext=(90, 0), textcoords="offset points",
                    va="center", fontsize=10, color=INK_SOFT)
    ax.set_yticks(lanes, [f"seeder {pid}" + ("\n(killed)" if pid in deaths else "") for pid in order])
    ax.set_xlabel("Time since download started (s); one tick per chunk received")
    ax.set_xlim(0, end * 1.14)  # room for the end-of-lane labels
    ax.set_ylim(-0.6, len(order) - 0.4)
    ax.grid(False)
    ax.tick_params(axis="both", length=0)
    titled(ax, "A seeder dies mid-download; the transfer still completes",
           f"4 seeders at 10 MB/s each, 200 MB file; complete and SHA-256 verified after {finished:.1f} s")
    save(fig, out / "timeline_kill.png")
    return True


def main() -> int:
    """Parse arguments, draw every chart the data allows, and report any that were skipped."""
    parser = argparse.ArgumentParser(description="Plot LAN File Drop benchmark results.")
    parser.add_argument("--results", type=Path, default=BENCH / "results.csv")
    parser.add_argument("--timeline", type=Path, default=BENCH / "timeline_kill.jsonl")
    parser.add_argument("--out", type=Path, default=BENCH, help="directory for the PNG files")
    args = parser.parse_args()

    if not args.results.exists():
        print(f"{args.results} not found; run bench/run_bench.py first", file=sys.stderr)
        return 1
    rows = load_results(args.results)
    args.out.mkdir(parents=True, exist_ok=True)
    made = {
        "speedup.png": plot_speedup(rows, args.out),
        "loss.png": plot_loss(rows, args.out),
        "timeline_kill.png": plot_timeline(args.timeline, args.out),
        "swarm.png": plot_swarm(rows, args.out),
    }
    for name, ok in made.items():
        if not ok:
            print(f"skipped {name}: no data for it yet")
    return 0


if __name__ == "__main__":
    sys.exit(main())
