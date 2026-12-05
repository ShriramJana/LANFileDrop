#!/bin/sh
# Container entrypoint: optional network impairment, then `lanfd "$@"`.
#
# Environment:
#   LANFD_LOSS_PCT  if set and non-zero, drop this percentage of outgoing
#                   packets (tc netem) before the peer starts. Applying it
#                   here, before any traffic flows, guarantees the whole run
#                   is measured under loss.
#   LANFD_LOG_DIR   if set, write the JSON-lines event log to
#                   $LANFD_LOG_DIR/<hostname>.jsonl. The hostname is unique
#                   per container, so scaled replicas never share a file.
set -e

# The container runs as root (tc needs it) and writes logs and downloads into
# a directory bind-mounted from the host. With the default umask those would
# be root-owned and, on Linux, impossible for the host user to delete before
# the next run. A zero umask leaves them removable by anyone.
umask 000

if [ -n "${LANFD_LOSS_PCT:-}" ] && [ "${LANFD_LOSS_PCT}" != "0" ]; then
    netem add "${LANFD_LOSS_PCT}"
fi

if [ -n "${LANFD_LOG_DIR:-}" ]; then
    mkdir -p "${LANFD_LOG_DIR}"
    # --log is a global flag and is accepted after the sub-command's arguments.
    set -- "$@" --log "${LANFD_LOG_DIR}/$(hostname).jsonl"
fi

# exec replaces the shell so that lanfd is the process that receives SIGTERM
# from `docker stop` and can shut down cleanly.
exec lanfd "$@"
