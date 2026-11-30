#!/bin/sh
# Apply or clear random packet loss on a network interface with tc netem.
#
# netem ("network emulator") is a Linux queueing discipline that sits on an
# interface's *outgoing* path and can drop, delay or reorder packets. Running
# it inside every container therefore impairs both directions of every
# connection, which approximates a lossy wireless LAN.
#
# Usage (inside a container; needs the NET_ADMIN capability):
#   netem.sh add <loss_percent> [dev]   e.g. netem.sh add 5
#   netem.sh clear [dev]
#   netem.sh show [dev]
#
# From the host, for a running container:
#   docker exec <container> netem add 1
set -e

action="${1:-show}"

case "$action" in
    add)
        loss="${2:?usage: netem.sh add <loss_percent> [dev]}"
        dev="${3:-eth0}"
        # `replace` (rather than `add`) makes the command idempotent: it
        # works whether or not a netem qdisc is already installed.
        tc qdisc replace dev "$dev" root netem loss "${loss}%"
        echo "netem: ${loss}% loss on ${dev}"
        ;;
    clear)
        dev="${2:-eth0}"
        # Deleting fails harmlessly if no qdisc was installed.
        tc qdisc del dev "$dev" root 2>/dev/null || true
        echo "netem: cleared on ${dev}"
        ;;
    show)
        dev="${2:-eth0}"
        tc qdisc show dev "$dev"
        ;;
    *)
        echo "usage: netem.sh {add <loss_percent> [dev] | clear [dev] | show [dev]}" >&2
        exit 2
        ;;
esac
