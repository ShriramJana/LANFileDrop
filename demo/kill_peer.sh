#!/usr/bin/env bash
# Robustness demo: kill a seeder in the middle of a download.
#
# Four seeders share a file. A downloader starts pulling from all four; a
# few seconds in, one seeder is killed with SIGKILL (no goodbye, exactly
# like a crash or a pulled cable). Watch the progress line: the dead peer's
# chunk count stops, the other three keep climbing, and the download still
# finishes with a matching SHA-256.
#
# Usage:
#   demo/kill_peer.sh            # peers in Docker containers
#   demo/kill_peer.sh --local    # peers as local processes
#
# LANFD_KILL_AFTER (default 3) sets how many seconds into the download the
# seeder is killed.

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
KILL_AFTER="${LANFD_KILL_AFTER:-3}"

prepare
say "Starting 4 seeders (upload cap ${LANFD_UPLOAD_LIMIT}/s each)"
start_seeders 4
wait_ready 4

say "Downloading; one seeder will be killed after ${KILL_AFTER} s"
# The kill runs in the background so the download's live progress stays in
# the foreground where the audience can see it.
( sleep "$KILL_AFTER"; kill_one_seeder; printf '\n\033[1;31m>>> seeder killed <<<\033[0m\n' ) &
KILLER=$!
run_downloader
# Wait for the killer only. A bare `wait` would also wait for the local-mode
# seeders, which run until this script's cleanup stops them.
wait "$KILLER"

say "What the downloader logged about the dead peer"
show_events peer_dead

say "Integrity check"
verify_output
