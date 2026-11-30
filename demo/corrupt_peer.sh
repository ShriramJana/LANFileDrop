#!/usr/bin/env bash
# Integrity demo: one seeder serves corrupted chunks.
#
# Three honest seeders and one that flips a byte in a fraction of the chunks
# it sends. The downloader hashes every chunk against the manifest before
# writing it, so each bad chunk is detected, discarded and fetched again
# from a different peer. After three bad chunks the faulty peer is dropped.
# The "bad" counter in the progress line shows the detections as they happen.
#
# Usage:
#   demo/corrupt_peer.sh            # peers in Docker containers
#   demo/corrupt_peer.sh --local    # peers as local processes
#
# LANFD_CORRUPT_RATE (default 0.2) is the faulty seeder's corruption probability.

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
export LANFD_CORRUPT_RATE="${LANFD_CORRUPT_RATE:-0.2}"

prepare
say "Starting 3 honest seeders and 1 that corrupts ${LANFD_CORRUPT_RATE} of its chunks"
start_seeders 3 badseeder --corrupt-rate "$LANFD_CORRUPT_RATE"
wait_ready 4

say "Downloading"
run_downloader

say "Corrupt chunks detected by SHA-256: $(count_events chunk_bad)"
show_events chunk_bad
say "Faulty peer dropped"
show_events peer_dead

say "Integrity check"
verify_output
