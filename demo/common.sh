#!/usr/bin/env bash
# Shared setup for the demo scripts. Sourced, not executed.
#
# Two ways to run the same demo:
#
#   docker (default)  every peer is a container on a private bridge network,
#                     so the demo does not depend on the classroom network.
#   --local           every peer is a process on this machine. Needs only
#                     Python, but relies on the host network delivering UDP
#                     broadcast back to local sockets (it does on a normal
#                     Wi-Fi or Ethernet connection).
#
# Tunables (environment variables):
#   LANFD_DEMO_SIZE_MB   size of the test file, if one has to be created (default 200)
#   LANFD_UPLOAD_LIMIT   per-peer upload cap        (default 5MB)
#   PYTHON               interpreter for --local    (default python3)
#
# The cap is lower than in the benchmarks on purpose: at 5 MB/s per seeder
# the download lasts long enough for an audience to watch it react.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE=docker
[ "${1:-}" = "--local" ] && MODE=local

SIZE_MB="${LANFD_DEMO_SIZE_MB:-200}"
export LANFD_UPLOAD_LIMIT="${LANFD_UPLOAD_LIMIT:-5MB}"
PYTHON="${PYTHON:-python3}"
DATA_DIR="$ROOT/bench/data"
DEMO_DIR="$ROOT/bench/out/demo"
TEST_FILE="$DATA_DIR/testfile.bin"
export LANFD_DATA="$DATA_DIR" LANFD_OUT="$DEMO_DIR"
LOCAL_PIDS=()

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }

compose() { docker compose -p lanfd-demo -f "$ROOT/docker/docker-compose.yml" "$@"; }

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | cut -d' ' -f1
    else shasum -a 256 "$1" | cut -d' ' -f1; fi
}

prepare() {
    mkdir -p "$DATA_DIR"
    # An existing test file (for example the one the benchmarks use) is reused as is.
    if [ ! -f "$TEST_FILE" ]; then
        say "Generating a ${SIZE_MB} MB random test file"
        head -c $((SIZE_MB * 1048576)) /dev/urandom > "$TEST_FILE"
    fi
    rm -rf "$DEMO_DIR"
    mkdir -p "$DEMO_DIR/logs"
    if [ "$MODE" = docker ]; then
        compose --profile '*' down --remove-orphans -t 2 >/dev/null 2>&1 || true
        compose build seeder >/dev/null 2>&1 || { echo "docker build failed; run: docker compose -f docker/docker-compose.yml build" >&2; exit 1; }
    fi
}

cleanup() {
    if [ "$MODE" = docker ]; then
        compose --profile '*' down --remove-orphans -t 2 >/dev/null 2>&1 || true
    else
        for pid in "${LOCAL_PIDS[@]:-}"; do kill "$pid" 2>/dev/null || true; done
    fi
}
trap cleanup EXIT

# start_seeders <healthy_count> [<faulty_service> <local_fault_flag> <value>]
#   e.g. start_seeders 3 badseeder --corrupt-rate 0.2
start_seeders() {
    local healthy="$1" service="${2:-}" flag="${3:-}" value="${4:-}"
    if [ "$MODE" = docker ]; then
        if [ -n "$service" ]; then
            case "$service" in badseeder) profile=corrupt ;; dyingseeder) profile=kill ;; esac
            compose --profile "$profile" up -d --scale "seeder=$healthy" >/dev/null 2>&1
        else
            compose up -d --scale "seeder=$healthy" >/dev/null 2>&1
        fi
    else
        cd "$ROOT"
        for i in $(seq 1 "$healthy"); do
            "$PYTHON" -m lanfiledrop seed "$TEST_FILE" --upload-limit "$LANFD_UPLOAD_LIMIT" \
                --log "$DEMO_DIR/logs/seeder$i.jsonl" >/dev/null 2>&1 &
            LOCAL_PIDS+=($!)
            # Detach from job control so the shell prints no "Killed" notice
            # in the middle of the demo when a seeder is terminated.
            disown "$!"
        done
        if [ -n "$flag" ]; then
            "$PYTHON" -m lanfiledrop seed "$TEST_FILE" --upload-limit "$LANFD_UPLOAD_LIMIT" "$flag" "$value" \
                --log "$DEMO_DIR/logs/faulty.jsonl" >/dev/null 2>&1 &
            LOCAL_PIDS+=($!)
            disown "$!"
        fi
    fi
}

# wait_ready <count>: block until <count> seeders have hashed the file and are serving.
wait_ready() {
    local want="$1" have=0
    for _ in $(seq 1 240); do
        # `|| true`: grep exits non-zero while no log matches yet, which under
        # `set -e -o pipefail` would otherwise end the script on the first poll.
        have=$({ grep -l '"event":"seeding"' "$DEMO_DIR"/logs/*.jsonl 2>/dev/null || true; } | wc -l | tr -d ' ')
        [ "$have" -ge "$want" ] && return 0
        sleep 0.25
    done
    echo "only $have/$want seeders became ready" >&2
    exit 1
}

# kill_one_seeder: terminate one healthy seeder the hard way (SIGKILL), as a crash would.
kill_one_seeder() {
    if [ "$MODE" = docker ]; then
        docker kill "$(compose ps -q seeder | head -n 1)" >/dev/null
    else
        kill -9 "${LOCAL_PIDS[0]}"
    fi
}

# run_downloader: download the test file in the foreground with live progress.
run_downloader() {
    if [ "$MODE" = docker ]; then
        compose run --rm -e LANFD_LOG_DIR=/out/logs/downloader downloader \
            get testfile.bin --out /out/download --exit-when-done --upload-limit "$LANFD_UPLOAD_LIMIT"
    else
        mkdir -p "$DEMO_DIR/logs/downloader"
        (cd "$ROOT" && "$PYTHON" -m lanfiledrop get testfile.bin --out "$DEMO_DIR/download" \
            --exit-when-done --log "$DEMO_DIR/logs/downloader/downloader.jsonl")
    fi
}

# show_events <event_name>: print the downloader's log lines for one event type.
show_events() {
    grep -h "\"event\":\"$1\"" "$DEMO_DIR"/logs/downloader/*.jsonl 2>/dev/null || true
}

count_events() {
    show_events "$1" | wc -l | tr -d ' '
}

# verify_output: compare the SHA-256 of the downloaded file with the source.
verify_output() {
    local want got
    want="$(sha256_of "$TEST_FILE")"
    got="$(sha256_of "$DEMO_DIR/download/testfile.bin")"
    echo "source   sha256: $want"
    echo "download sha256: $got"
    if [ "$want" = "$got" ]; then
        printf '\033[1;32mIDENTICAL\033[0m\n'
    else
        printf '\033[1;31mMISMATCH\033[0m\n'
        exit 1
    fi
}
