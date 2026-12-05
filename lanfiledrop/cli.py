"""Command-line interface: ``lanfd seed | get | peers``.

This module only translates between the terminal and the ``Peer`` API:
it parses flags, builds a ``PeerConfig``, starts a peer, prints progress,
and turns Ctrl-C into an orderly shutdown. No protocol logic lives here.

    lanfd seed <path>            share a file until Ctrl-C
    lanfd get <name|file_id>     download from the LAN, then keep seeding
    lanfd peers                  show who is out there

Run as ``python -m lanfiledrop <command>`` from a clone, or as ``lanfd``
after ``pip install .``.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import signal
import sys
import time
from typing import Any, Awaitable

from . import __version__
from .discovery import DEFAULT_BCAST_ADDR, DEFAULT_DISC_PORT, DiscoveryService
from .download import (DEFAULT_MAX_PEERS, DEFAULT_PIPELINE, STALL_TIMEOUT, DownloadError, DownloadProgress,
                       DownloadResult)
from .log import EventLog, setup_logging
from .manifest import DEFAULT_CHUNK_SIZE
from .peer import DEFAULT_TCP_PORT, Peer, PeerConfig
from .peer_table import PeerTable
from .protocol import MAX_PAYLOAD_LEN
from .scheduler import POLICIES

_SIZE_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*([KMG]?)(?:I?B)?$", re.IGNORECASE)
_UNIT = {"": 1, "K": 1024, "M": 1024**2, "G": 1024**3}


# ---------------------------------------------------------------------------
# Argument types
# ---------------------------------------------------------------------------

def parse_size(text: str) -> int:
    """Parse ``"10MB"``, ``"512K"``, ``"1048576"`` into a byte count.

    Units are binary (1 MB = 1024 * 1024 bytes) and "MB" and "MiB" are
    synonyms, so that ``--chunk-size 1MB`` is exactly the 1 MiB default and
    a 200-chunk file at ``--upload-limit 10MB`` takes exactly 20 seconds.
    """
    match = _SIZE_RE.match(text.strip())
    if not match:
        raise argparse.ArgumentTypeError(f"invalid size {text!r} (examples: 10MB, 512K, 1048576)")
    value = int(float(match.group(1)) * _UNIT[match.group(2).upper()])
    if value <= 0:
        raise argparse.ArgumentTypeError("size must be positive")
    return value


def _chunk_size(text: str) -> int:
    """argparse type: a size no larger than the protocol's maximum chunk."""
    value = parse_size(text)
    if value > MAX_PAYLOAD_LEN:
        raise argparse.ArgumentTypeError(f"chunk size may not exceed {format_size(MAX_PAYLOAD_LEN)}")
    return value


def _port(text: str) -> int:
    """argparse type: a port number; 0 means "any free port"."""
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid port {text!r}") from None
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError("port must be between 0 and 65535")
    return value


def _rate(text: str) -> float:
    """argparse type: a probability between 0 and 1."""
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid probability {text!r}") from None
    if not 0.0 <= value <= 1.0:
        raise argparse.ArgumentTypeError("probability must be between 0 and 1")
    return value


def _positive_int(text: str) -> int:
    """argparse type: an integer of at least 1."""
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"invalid integer {text!r}") from None
    if value < 1:
        raise argparse.ArgumentTypeError("value must be at least 1")
    return value


def format_size(n: float) -> str:
    """Human-readable size using the same binary units ``parse_size`` accepts."""
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} GB"


# ---------------------------------------------------------------------------
# Parser
# ---------------------------------------------------------------------------

def _add_global_flags(parser: argparse.ArgumentParser, *, on_subcommand: bool) -> None:
    """Add the flags shared by every command.

    They are registered on the top-level parser *and* on each sub-parser so
    that both ``lanfd -v seed f`` and ``lanfd seed f -v`` work. On the
    sub-parsers the default is SUPPRESS: otherwise a sub-parser's default
    would overwrite a value the user supplied before the command name.
    """
    def default(value: Any) -> Any:
        """The real default on the top-level parser, SUPPRESS on a sub-parser."""
        return argparse.SUPPRESS if on_subcommand else value

    group = parser.add_argument_group("global options")
    group.add_argument("--bcast-addr", metavar="ADDR", default=default(DEFAULT_BCAST_ADDR),
                       help=f"discovery broadcast address (default {DEFAULT_BCAST_ADDR})")
    group.add_argument("--disc-port", metavar="PORT", type=_port, default=default(DEFAULT_DISC_PORT),
                       help=f"discovery UDP port (default {DEFAULT_DISC_PORT})")
    group.add_argument("--log", metavar="FILE", default=default(None),
                       help="append a JSON-lines event log to FILE (used by the benchmarks)")
    group.add_argument("-v", "--verbose", action="store_true", default=default(False),
                       help="print debug diagnostics to stderr")


def _add_serving_flags(parser: argparse.ArgumentParser) -> None:
    """Flags for commands that run a transfer server (``seed`` and ``get``)."""
    parser.add_argument("--port", type=_port, default=None,
                        help=f"TCP transfer port (default {DEFAULT_TCP_PORT}, or any free port if that is taken)")
    parser.add_argument("--upload-limit", metavar="RATE", type=parse_size, default=None,
                        help="cap total upload rate, e.g. 10MB (per second); emulates a constrained uplink")
    faults = parser.add_argument_group("fault injection (demo/testing only)")
    faults.add_argument("--corrupt-rate", metavar="P", type=_rate, default=0.0,
                        help="when serving, flip a byte in fraction P of chunks")
    faults.add_argument("--die-after", metavar="N", type=_positive_int, default=None,
                        help="hard-exit after serving N chunks")


def build_parser() -> argparse.ArgumentParser:
    """Build the argument parser: one sub-parser per command."""
    parser = argparse.ArgumentParser(
        prog="lanfd",
        description="LAN File Drop: peer-to-peer file sharing over a local network. "
                    "No server, no configuration: peers find each other by UDP broadcast.",
    )
    parser.add_argument("--version", action="version", version=f"lanfd {__version__}")
    _add_global_flags(parser, on_subcommand=False)
    sub = parser.add_subparsers(dest="command", metavar="<command>")

    seed = sub.add_parser("seed", help="share a file",
                          description="Share a file. Builds the manifest, announces it, and serves until Ctrl-C.")
    seed.add_argument("path", help="file to share")
    seed.add_argument("--chunk-size", metavar="SIZE", type=_chunk_size, default=DEFAULT_CHUNK_SIZE,
                      help="chunk size (default 1MB)")
    _add_serving_flags(seed)
    _add_global_flags(seed, on_subcommand=True)

    get = sub.add_parser("get", help="download a file from peers on the LAN",
                         description="Discover sources, download from them in parallel, verify, then keep seeding.")
    get.add_argument("query", metavar="name|file_id", help="file name, file_id, or file_id prefix (8+ hex chars)")
    get.add_argument("--out", metavar="DIR", default=".", help="output directory (default: current directory)")
    get.add_argument("--max-peers", type=_positive_int, default=DEFAULT_MAX_PEERS,
                     help=f"maximum simultaneous source peers (default {DEFAULT_MAX_PEERS})")
    get.add_argument("--pipeline", type=_positive_int, default=DEFAULT_PIPELINE,
                     help=f"outstanding chunk requests per connection (default {DEFAULT_PIPELINE})")
    get.add_argument("--policy", choices=POLICIES, default="rarest",
                     help="piece selection policy (default rarest)")
    get.add_argument("--timeout", metavar="SECS", type=float, default=STALL_TIMEOUT,
                     help=f"give up if no source is found, or no progress is possible, for this long "
                          f"(default {STALL_TIMEOUT:.0f})")
    get.add_argument("--exit-when-done", action="store_true",
                     help="exit after the download instead of continuing to seed")
    _add_serving_flags(get)
    _add_global_flags(get, on_subcommand=True)

    peers = sub.add_parser("peers", help="list peers discovered on the LAN",
                           description="Listen for announcements and print the peers and files found.")
    peers.add_argument("--wait", metavar="SECS", type=float, default=3.0,
                       help="how long to listen (default 3)")
    _add_global_flags(peers, on_subcommand=True)
    return parser


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _config_from(args: argparse.Namespace) -> PeerConfig:
    """Build the peer configuration from parsed ``seed`` / ``get`` arguments."""
    return PeerConfig(
        tcp_port=args.port,
        disc_port=args.disc_port,
        bcast_addr=args.bcast_addr,
        upload_limit=args.upload_limit,
        corrupt_rate=args.corrupt_rate,
        die_after=args.die_after,
    )


def _install_stop_event() -> asyncio.Event:
    """Return an event that is set on Ctrl-C (SIGINT) or SIGTERM.

    SIGTERM matters because that is what ``docker stop`` sends. Handling the
    signals as an event (instead of letting KeyboardInterrupt unwind the
    stack) lets the peer close its sockets and files in an orderly way.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass  # Windows: Ctrl-C arrives as KeyboardInterrupt, handled in main()
    return stop


async def _run_until_stopped(work: Awaitable[Any], stop: asyncio.Event) -> Any:
    """Await ``work`` unless ``stop`` fires first; returns None if interrupted."""
    task = asyncio.ensure_future(work)
    stopper = asyncio.ensure_future(stop.wait())
    try:
        await asyncio.wait({task, stopper}, return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            return task.result()
        return None
    finally:
        for pending in (task, stopper):
            if not pending.done():
                pending.cancel()
        await asyncio.gather(task, stopper, return_exceptions=True)


class ProgressPrinter:
    """Renders download progress on one terminal line.

    On a terminal the line is redrawn in place. When output is redirected
    (a log file, ``docker logs``) carriage returns would make a mess, so a
    plain line is printed every couple of seconds instead.
    """

    def __init__(self) -> None:
        """Detect once whether stdout is a terminal."""
        self._tty = sys.stdout.isatty()
        self._last_plain = 0.0

    def __call__(self, p: DownloadProgress) -> None:
        """Progress callback: draw one snapshot."""
        percent = 100.0 * p.chunks_done / p.chunks_total if p.chunks_total else 100.0
        sources = " ".join(f"{pid}:{count}" for pid, count in sorted(p.chunks_by_peer.items()))
        line = (f"{p.name}  {percent:5.1f}%  {p.chunks_done}/{p.chunks_total} chunks  "
                f"{p.mb_per_s:5.1f} MB/s  bad {p.bad_chunks}  | {sources}")
        if self._tty:
            # \r returns to column 0; ESC[K clears the remains of a longer previous line.
            sys.stdout.write("\r" + line + "\x1b[K")
            sys.stdout.flush()
        elif time.monotonic() - self._last_plain >= 2.0 or p.chunks_done == p.chunks_total:
            self._last_plain = time.monotonic()
            print(line, flush=True)

    def finish(self) -> None:
        """End the in-place progress line so later output starts on a fresh line."""
        if self._tty:
            sys.stdout.write("\n")
            sys.stdout.flush()


def _print_result(result: DownloadResult) -> None:
    """Print the end-of-download summary, including how many chunks each peer supplied."""
    print(f"Done: {result.path}")
    print(f"  {format_size(result.size)} in {result.seconds:.2f} s ({result.mb_per_s:.1f} MB/s), "
          f"SHA-256 verified, {result.bad_chunks} corrupt chunk(s) detected and re-fetched")
    for pid, count in sorted(result.chunks_by_peer.items()):
        print(f"  {count:5d} chunks from {pid}")


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

async def _cmd_seed(args: argparse.Namespace) -> int:
    """``lanfd seed``: share one file until interrupted. Returns the exit status."""
    if not os.path.isfile(args.path):
        print(f"lanfd: {args.path}: not a file", file=sys.stderr)
        return 1
    stop = _install_stop_event()
    async with Peer(_config_from(args), events=EventLog(args.log)) as peer:
        print(f"Hashing {args.path} ...", flush=True)
        manifest = await peer.seed(args.path, args.chunk_size)
        print(f"Seeding {manifest.name} ({format_size(manifest.size)}, {manifest.num_chunks} chunks)")
        print(f"  file_id: {manifest.file_id}")
        print(f"  peer_id: {peer.peer_id}   TCP port: {peer.port}")
        print("Press Ctrl-C to stop.", flush=True)
        await stop.wait()
    return 0


async def _cmd_get(args: argparse.Namespace) -> int:
    """``lanfd get``: download a file, report the outcome, then keep seeding unless
    ``--exit-when-done`` was given. Returns the exit status.
    """
    stop = _install_stop_event()
    progress = ProgressPrinter()
    async with Peer(_config_from(args), events=EventLog(args.log)) as peer:
        print(f"Looking for '{args.query}' on the LAN (peer_id {peer.peer_id}) ...", flush=True)
        try:
            result = await _run_until_stopped(
                peer.download(
                    args.query, args.out, max_peers=args.max_peers, pipeline=args.pipeline,
                    policy=args.policy, discover_timeout=args.timeout, stall_timeout=args.timeout,
                    on_progress=progress,
                ),
                stop,
            )
        except (DownloadError, FileExistsError) as exc:
            progress.finish()
            print(f"lanfd: {exc}", file=sys.stderr)
            return 1
        progress.finish()
        if result is None:
            print("Interrupted; the partial download is kept and will resume next time.")
            return 130
        _print_result(result)
        if not args.exit_when_done:
            print("Seeding the downloaded file. Press Ctrl-C to stop.", flush=True)
            await stop.wait()
    return 0


async def _cmd_peers(args: argparse.Namespace) -> int:
    """``lanfd peers``: listen for ``--wait`` seconds and print the peers and files heard."""
    table = PeerTable()
    # announce=False: observe the LAN without appearing in other peers' tables.
    discovery = DiscoveryService("observer", table, bcast_addr=args.bcast_addr, port=args.disc_port,
                                 announce=False)
    await discovery.start()
    try:
        await asyncio.sleep(args.wait)
    finally:
        await discovery.stop()

    peers = table.peers()
    if not peers:
        print("No peers found. If peers are running, a firewall or Wi-Fi client isolation "
              "may be blocking UDP broadcast.")
        return 0
    print(f"{'PEER':<10}{'ADDRESS':<23}{'CHUNKS':<12}{'SIZE':<11}{'FILE_ID':<18}NAME")
    for peer in sorted(peers, key=lambda p: p.peer_id):
        address = f"{peer.ip}:{peer.tcp_port}"
        if not peer.files:
            print(f"{peer.peer_id:<10}{address:<23}(no files)")
        for ad in peer.files.values():
            chunks = f"{ad.chunks_have}/{ad.chunks_total}"
            print(f"{peer.peer_id:<10}{address:<23}{chunks:<12}{format_size(ad.size):<11}"
                  f"{ad.file_id[:16]:<18}{ad.name}")
    return 0


_COMMANDS = {"seed": _cmd_seed, "get": _cmd_get, "peers": _cmd_peers}


def main(argv: list[str] | None = None) -> int:
    """Entry point for ``lanfd`` and ``python -m lanfiledrop``.

    Returns:
        Process exit status: 0 success, 1 runtime error, 2 usage error,
        130 interrupted.
    """
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 2
    setup_logging(args.verbose)
    try:
        return asyncio.run(_COMMANDS[args.command](args))
    except KeyboardInterrupt:
        return 130
    except OSError as exc:
        # Typically a port that is already in use or a file that cannot be read.
        print(f"lanfd: {exc}", file=sys.stderr)
        return 1
