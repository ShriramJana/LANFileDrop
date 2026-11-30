"""Command-line interface skeleton: ``lanfd seed | get | peers``.

The command handlers are filled in as the components they drive are built;
at this stage the parser exists so that ``python -m lanfiledrop --help``
documents the intended interface.
"""

from __future__ import annotations

import argparse

from . import __version__


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level argument parser with one sub-parser per command."""
    parser = argparse.ArgumentParser(
        prog="lanfd",
        description="LAN File Drop: peer-to-peer file sharing over a local network.",
    )
    parser.add_argument("--version", action="version", version=f"lanfd {__version__}")
    sub = parser.add_subparsers(dest="command", metavar="<command>")
    sub.add_parser("seed", help="share a file")
    sub.add_parser("get", help="download a file from peers on the LAN")
    sub.add_parser("peers", help="list peers discovered on the LAN")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point. Returns a process exit status."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 2
    parser.error(f"'{args.command}' is not implemented yet")
    return 2
