#!/usr/bin/env python3
"""Draw docs/architecture.png: the component diagram used in the report and slides.

The figure has two halves:

* top:    the network view, i.e. peers on one LAN sharing a UDP broadcast
          domain for discovery and talking pairwise over TCP for transfer;
* bottom: the components inside a single peer process and how data flows
          between them.

Generating the diagram from code keeps it in step with the module layout:
when a component is renamed, change it here and re-run

    python docs/make_architecture.py

Requires matplotlib.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parent / "architecture.png"

INK = "#191919"
INK_SOFT = "#666666"
UDP = "#f47230"      # everything belonging to discovery
TCP = "#257de0"      # everything belonging to transfer
DISK = "#00b894"     # storage
BOX = "#f6f7f9"
EDGE = "#c9ced6"


def box(ax, x, y, w, h, title, subtitle="", edge=EDGE, fill=BOX, bold=True):
    """A rounded rectangle with a title and an optional second line."""
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.12",
                                linewidth=1.4, edgecolor=edge, facecolor=fill, zorder=2))
    ax.text(x + w / 2, y + h / 2 + (0.13 if subtitle else 0), title, ha="center", va="center",
            fontsize=10, fontweight="bold" if bold else "normal", color=INK, zorder=3)
    if subtitle:
        ax.text(x + w / 2, y + h / 2 - 0.17, subtitle, ha="center", va="center",
                fontsize=8, color=INK_SOFT, zorder=3)


def arrow(ax, start, end, colour=INK_SOFT, style="-|>", label="", label_xy=None, both=False, curve=0.0):
    """An arrow between two points, optionally double-headed and labelled."""
    ax.add_patch(FancyArrowPatch(start, end, arrowstyle="<|-|>" if both else style, mutation_scale=12,
                                 linewidth=1.5, color=colour, zorder=1,
                                 connectionstyle=f"arc3,rad={curve}"))
    if label:
        lx, ly = label_xy or ((start[0] + end[0]) / 2, (start[1] + end[1]) / 2)
        ax.text(lx, ly, label, ha="center", va="center", fontsize=8, color=INK_SOFT, zorder=4,
                bbox=dict(facecolor="white", edgecolor="none", pad=1.5))


def draw_network(ax):
    """Top half: four peers, one broadcast domain, pairwise TCP."""
    ax.text(0.2, 9.55, "Network view: peers on one LAN", fontsize=12, fontweight="bold", color=INK)

    # The broadcast domain is drawn as a bus that every peer taps into.
    ax.plot([0.6, 13.4], [8.75, 8.75], color=UDP, linewidth=3, solid_capstyle="round", zorder=1)
    ax.text(7.0, 9.0, "UDP broadcast, port 50000: ANNOUNCE every 2 s, DISCOVER at startup",
            ha="center", fontsize=9, color=INK)

    peers = [(1.0, "Peer A", "seeder: all chunks"), (4.4, "Peer B", "downloading: 120 / 200"),
             (7.8, "Peer C", "downloading: 45 / 200"), (11.2, "Peer D", "seeder: all chunks")]
    for x, name, state in peers:
        box(ax, x, 6.9, 1.8, 0.9, name, state)
        ax.plot([x + 0.9, x + 0.9], [7.8, 8.75], color=UDP, linewidth=1.5, zorder=1)

    # TCP links: every peer that has a chunk serves it, including B and C to each other.
    arrow(ax, (2.8, 7.35), (4.4, 7.35), TCP, both=True)
    arrow(ax, (6.2, 7.35), (7.8, 7.35), TCP, both=True)
    arrow(ax, (9.6, 7.35), (11.2, 7.35), TCP, both=True)
    arrow(ax, (1.9, 6.9), (8.7, 6.9), TCP, both=True, curve=0.16)
    arrow(ax, (5.3, 6.9), (12.1, 6.9), TCP, both=True, curve=0.16)
    ax.text(7.0, 5.95, "TCP, port 50001: framed messages (JSON header + raw chunk bytes), "
                       "4 pipelined requests per connection",
            ha="center", fontsize=9, color=INK)


def draw_peer(ax):
    """Bottom half: the components of one peer process."""
    ax.add_patch(FancyBboxPatch((0.3, 0.25), 13.4, 5.05, boxstyle="round,pad=0.02,rounding_size=0.15",
                                linewidth=1.2, edgecolor=EDGE, facecolor="white", zorder=0))
    ax.text(0.5, 4.95, "Inside one peer process (single asyncio event loop)",
            fontsize=12, fontweight="bold", color=INK)

    # Row 1: discovery path (left) and the download path (centre/right).
    box(ax, 0.7, 3.5, 2.3, 0.9, "DiscoveryService", "UDP announce / listen", edge=UDP)
    box(ax, 3.9, 3.5, 1.9, 0.9, "PeerTable", "who has which file")
    box(ax, 6.7, 3.5, 2.7, 0.9, "Download + Scheduler", "which chunk from which peer", edge=TCP)
    box(ax, 10.6, 3.5, 2.6, 0.9, "PeerConnection x N", "TCP client, pipelined", edge=TCP)

    # Row 2: what the peer offers to others.
    box(ax, 0.7, 1.9, 2.3, 0.9, "CLI  /  Peer", "seed, get, peers")
    box(ax, 6.7, 1.9, 2.7, 0.9, "ChunkStore", "SHA-256 before write and serve", edge=DISK)
    box(ax, 10.6, 1.9, 2.6, 0.9, "TransferServer", "TCP listener, HAVE push", edge=TCP)

    # Row 3: supporting pieces.
    box(ax, 3.9, 0.5, 1.9, 0.8, "Manifest", "chunk hashes, file_id", bold=False)
    box(ax, 6.7, 0.5, 2.7, 0.8, ".part file on disk", "positional writes", edge=DISK, bold=False)
    box(ax, 10.6, 0.5, 2.6, 0.8, "TokenBucket / Faults", "upload cap, demo failures", bold=False)

    arrow(ax, (3.0, 3.95), (3.9, 3.95), UDP, label="peers")
    arrow(ax, (5.8, 3.95), (6.7, 3.95), label="sources")
    arrow(ax, (9.4, 3.95), (10.6, 3.95), TCP, label="requests")
    arrow(ax, (8.05, 3.5), (8.05, 2.8), DISK, label="verified chunks")
    arrow(ax, (9.4, 2.35), (10.6, 2.35), DISK, label="chunks")
    arrow(ax, (8.05, 1.9), (8.05, 1.3), DISK, both=True)
    arrow(ax, (11.9, 1.3), (11.9, 1.9))
    arrow(ax, (5.8, 0.9), (6.7, 2.1), label="hashes", label_xy=(6.1, 1.5))
    arrow(ax, (1.85, 2.8), (1.85, 3.5), label="starts")
    # ChunkStore's chunk count feeds back into what discovery announces.
    arrow(ax, (6.7, 2.35), (2.6, 3.5), UDP, label="chunks_have", label_xy=(4.6, 2.85))

    ax.text(13.45, 3.95, "to\npeers", ha="center", va="center", fontsize=8, color=INK_SOFT)
    ax.text(13.45, 2.35, "from\npeers", ha="center", va="center", fontsize=8, color=INK_SOFT)


def main() -> None:
    """Compose both halves and the colour key, then write the PNG."""
    fig, ax = plt.subplots(figsize=(14, 10))
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 10)
    ax.axis("off")
    draw_network(ax)
    draw_peer(ax)

    # Colour key: colour encodes which protocol a component belongs to.
    for i, (colour, label) in enumerate([(UDP, "discovery (UDP)"), (TCP, "transfer (TCP)"), (DISK, "storage")]):
        ax.plot([8.2 + i * 1.95, 8.5 + i * 1.95], [9.62, 9.62], color=colour, linewidth=3)
        ax.text(8.6 + i * 1.95, 9.62, label, va="center", fontsize=8.5, color=INK)

    fig.savefig(OUT, dpi=160, facecolor="white", bbox_inches="tight")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
