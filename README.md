# LAN File Drop

Peer-to-peer file sharing over a local network, with no server and no internet required.
Peers find each other by UDP broadcast, and every machine that holds a chunk of a file becomes a source for it.

**Course:** CS 4390 Computer Networks, Fall 2026 (final project)
**Team:** _add team member names here_

---

## Contents

1. [How it works](#1-how-it-works)
2. [Requirements](#2-requirements)
3. [Quick start on one machine](#3-quick-start-on-one-machine)
4. [Quick start on a real LAN](#4-quick-start-on-a-real-lan)
5. [Docker demo](#5-docker-demo)
6. [Tests and benchmarks](#6-tests-and-benchmarks)
7. [CLI reference](#7-cli-reference)
8. [Troubleshooting](#8-troubleshooting)
9. [Project layout](#9-project-layout)
10. [Evaluation results](#10-evaluation-results)
11. [Design notes and limitations](#11-design-notes-and-limitations)

---

## 1. How it works

![Architecture](docs/architecture.png)

* **Discovery (UDP broadcast, port 50000).** Every peer broadcasts a small JSON `ANNOUNCE` every
  2 seconds listing the files it holds. A peer that has just started broadcasts `DISCOVER`, and
  everyone answers at once, so discovery normally takes milliseconds. Nothing is configured.
* **Transfer (TCP, port 50001).** A custom framed protocol: a 4-byte length, a JSON header, then
  raw bytes. A downloader asks each source for its bitfield and requests chunks with up to four
  requests pipelined per connection.
* **Integrity.** A file is described by a manifest listing the SHA-256 of every 1 MiB chunk, and
  the file's ID is the SHA-256 of that manifest. Every chunk is hashed before it is written or
  served; a bad chunk is thrown away and fetched again from a different peer.
* **Scheduling.** A scheduler decides which chunk to request from which peer (rarest first,
  random among ties), reassigns the requests of a peer that dies or goes silent, drops a peer
  after three corrupt chunks, and duplicates the last few requests so a slow peer cannot stall
  the finish.
* **Everyone seeds.** A downloader serves each chunk as soon as it has verified it, while it is
  still downloading the rest.

The full message formats are in [docs/protocol.md](docs/protocol.md).

## 2. Requirements

* **Python 3.11 or newer.** The application uses only the standard library; there is nothing to
  install or compile.
* **pytest** to run the tests, **matplotlib** to draw the benchmark charts:
  `pip install pytest matplotlib`
* **Docker** with the Compose plugin for the multi-peer demo and the benchmarks.

All commands below are run from the repository root. `python -m lanfiledrop` works straight from
a clone (on systems where the interpreter is called `python3`, type that instead of `python`). Optionally, `pip install .` adds a `lanfd` command that is equivalent.

## 3. Quick start on one machine

Two terminals, both in the repository root.

**Terminal 1: share a file**

```
python -m lanfiledrop seed path/to/some/file.zip
```

```
Seeding file.zip (30.0 MB, 30 chunks)
  file_id: dbb506c27f2f4da646705cd814566f0d4b04958fd0ee11a7acd954169dd95dec
  peer_id: c1e1ee51   TCP port: 50001
Press Ctrl-C to stop.
```

**Terminal 2: find it and download it**

```
python -m lanfiledrop peers
python -m lanfiledrop get file.zip --out downloads
```

```
file.zip  100.0%  30/30 chunks  892.2 MB/s  bad 0  | c1e1ee51:30
Done: downloads/file.zip
  30.0 MB in 0.14 s (364.6 MB/s), SHA-256 verified, 0 corrupt chunk(s) detected and re-fetched
     30 chunks from c1e1ee51
```

The numbers after `|` show how many chunks each source peer supplied. After the download the
second peer keeps seeding the file until Ctrl-C (add `--exit-when-done` to exit instead).

To see parallel download on one machine, start a second seeder of the same file in a third
terminal and give each an upload cap, for example `--upload-limit 5MB`. Without a cap a single
local seeder is already as fast as the disk, so extra seeders make no visible difference.

Use `--out` with a directory other than the one holding the original: `get` refuses to overwrite
an existing file.

## 4. Quick start on a real LAN

Two or more laptops on the same Wi-Fi network or switch, each with a clone of this repository.

```
laptop A:   python -m lanfiledrop seed big-video.mp4
laptop B:   python -m lanfiledrop peers            # laptop A should be listed
laptop B:   python -m lanfiledrop get big-video.mp4 --out downloads
laptop C:   python -m lanfiledrop get big-video.mp4 --out downloads
```

Laptop C downloads from A and B at the same time, including from B while B is still downloading.

**If `peers` shows nothing:** many campus and guest Wi-Fi networks enable *client isolation*,
which blocks broadcast and direct traffic between clients. Use a phone hotspot, a home router or
a wired switch instead. On a machine with several network interfaces (VPN, Ethernet plus Wi-Fi)
you may need to name the LAN's broadcast address explicitly, for example
`--bcast-addr 192.168.1.255`. See [Troubleshooting](#8-troubleshooting) for firewall prompts.

## 5. Docker demo

Docker Compose runs several peers on a private bridge network. Each container has its own IP
address, so discovery and transfer behave as they do between real machines, on one laptop.

**Setup (once):**

```
mkdir -p bench/data
head -c 209715200 /dev/urandom > bench/data/testfile.bin      # 200 MB of random data
docker compose -f docker/docker-compose.yml build seeder
```

The commands below use this shell function as shorthand (works in bash and zsh):

```
compose() { docker compose -f docker/docker-compose.yml "$@"; }
```

**Demo 1: peer discovery with no configuration**

```
compose up -d --scale seeder=4
compose run --rm downloader peers
```

The four seeders are listed with the addresses Docker assigned them; none was configured anywhere.

**Demo 2: parallel chunk download**

```
compose run --rm downloader
```

The progress line shows chunks arriving from all four seeders at about 40 MB/s in total (each
seeder is capped at 10 MB/s), and the summary reports `SHA-256 verified`.

**Demo 3: integrity checking** (a seeder that corrupts 20% of its chunks)

```
demo/corrupt_peer.sh
```

The `bad` counter in the progress line rises as corrupt chunks are detected. The script then
prints each detection, shows the faulty peer being dropped after its third bad chunk, and
confirms that the downloaded file's SHA-256 equals the source's.

**Demo 4: robustness** (a seeder is killed mid-download)

```
demo/kill_peer.sh
```

One seeder is killed with `SIGKILL` three seconds into the download. Its chunk count stops, the
other three continue, and the file still completes and verifies.

Both demo scripts accept `--local` to run the peers as ordinary processes instead of containers
(no Docker needed), and clean up after themselves.

**Demo 5: evaluation**

```
python bench/run_bench.py
python bench/plot.py
```

See the next section. To stop the demo topology: `compose --profile '*' down`.

## 6. Tests and benchmarks

**Tests** (about 15 seconds, no Docker needed):

```
pip install pytest
python -m pytest
```

There are 173 tests: unit tests for the frame codec, manifest, bitfield, scheduler, peer table,
rate limiter and fault injector, plus integration tests that run several complete peers in one
process over localhost TCP (multi-seeder download, a corrupting seeder, a seeder dying
mid-transfer, an unresponsive peer, partial seeding, resume).

**Benchmarks** (about 15 minutes; needs Docker):

```
pip install matplotlib
python bench/run_bench.py            # all scenarios, 3 runs each
python bench/plot.py                 # draw the charts
```

Useful options: `--scenarios E1,E4`, `--runs 1`, `--size-mb 50`, `--fresh` (start a new
`results.csv`).

| Output | Contents |
|---|---|
| `bench/results.csv` | one row per downloader per run: `scenario,seeders,loss_pct,run,seconds,mb_per_s,bad_chunks,verified` |
| `bench/speedup.png` | download time with 1, 2 and 4 seeders |
| `bench/loss.png` | download time with 0%, 1% and 5% packet loss |
| `bench/timeline_kill.png` | chunk arrivals per seeder when one seeder dies |
| `bench/swarm.png` | three simultaneous downloaders: client-server versus swarm |
| `bench/timeline_kill.jsonl` | the event log behind the timeline chart |
| `bench/out/` | per-run event logs of every container (not under version control) |

Every run's output file is re-hashed on the host and compared with the source; the result is the
`verified` column.

## 7. CLI reference

```
lanfd seed <path> [--port 50001] [--upload-limit 10MB] [--chunk-size 1MB]
    Share a file. Builds the manifest, announces, serves until Ctrl-C.
    Prints file_id.

lanfd get <name|file_id> [--out DIR] [--max-peers 8] [--pipeline 4]
                         [--policy rarest|random] [--timeout 30]
                         [--port 50001] [--upload-limit ...] [--exit-when-done]
    Discover sources, download in parallel, verify, keep seeding.
    Prints live progress: % done, MB/s, chunks per source peer.
    A file_id may be abbreviated to its first 8 or more characters.

lanfd peers [--wait 3]
    Listen for announces and print discovered peers and their files.

Global flags (before or after the command):
  --bcast-addr ADDR   default 255.255.255.255
  --disc-port PORT    default 50000
  --log FILE          JSON-lines event log (used by bench)
  -v / --verbose

Fault-injection flags for seed and get (demo/testing only):
  --corrupt-rate P    when serving, flip a byte in fraction P of chunks
  --die-after N       hard-exit (os._exit) after serving N chunks
```

Sizes accept `K`, `M`, `G` suffixes (optionally followed by `B` or `iB`) and are binary:
`1MB` is 1,048,576 bytes. `--upload-limit` is per second and applies to the peer's total upload
across all connections.

If `--port` is not given, a peer uses TCP port 50001 when it is free and any free port otherwise,
which is what lets several peers run on one machine. The port is advertised by discovery, so
other peers never need to be told.

## 8. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| **macOS: "Do you want the application Python to accept incoming network connections?"** | Click **Allow**. If it was denied earlier: System Settings → Network → Firewall → Options, and allow incoming connections for Python. |
| **Windows: Windows Defender Firewall prompt** | Tick **Private networks** and click **Allow access**. If it was dismissed: Windows Security → Firewall & network protection → Allow an app through firewall → enable Python for private networks. Make sure the Wi-Fi network is set to *Private*, not *Public*. |
| **`peers` finds nothing on Wi-Fi** | Client isolation is blocking broadcast (common on campus and guest networks). Use a phone hotspot or a wired switch, or run the Docker demo. |
| **`peers` finds nothing on a machine with a VPN or several interfaces** | The broadcast leaves through the wrong interface. Pass the LAN's broadcast address: `--bcast-addr 192.168.1.255` (substitute your subnet's). Disconnecting the VPN also works. |
| **`get` says "no peer on the LAN advertises ..."** | Check the exact name with `lanfd peers`. Peers on different subnets cannot see each other. |
| **`[Errno 48]` / `[Errno 98] Address already in use` with `--port`** | Another program holds that TCP port. Omit `--port` to let the peer choose a free one. |
| **`Address already in use` on UDP 50000** | A non-LAN-File-Drop program holds the discovery port. Choose another with `--disc-port` on *every* peer. |
| **`... already exists; choose another --out directory`** | `get` never overwrites a file. Pass a different `--out`. |
| **Download was interrupted** | Run the same `get` command again. The `.part` file is re-verified and only missing chunks are fetched. |
| **`tc: Operation not permitted` in a container** | Packet-loss injection needs `cap_add: [NET_ADMIN]`, which `docker/docker-compose.yml` sets. Containers started by hand need `--cap-add NET_ADMIN`. |
| **Benchmarks show no speedup** | The upload cap is missing. On one machine links are effectively unlimited, so the benchmark sets `--upload-limit 10MB` on every peer. |

Add `-v` to any command for detailed diagnostics on stderr.

## 9. Project layout

```
lanfiledrop/
  cli.py          Parses commands and starts the Peer
  peer.py         Peer: wires all components of one process together
  discovery.py    DiscoveryService: UDP announce sender/listener -> PeerTable
  peer_table.py   PeerTable: known peers, advertised files, expiry
  protocol.py     Frame encoding/decoding and message types
  server.py       TransferServer: answers MANIFEST / BITFIELD / CHUNK requests, pushes HAVE
  client.py       PeerConnection: one outbound TCP connection with pipelined requests
  manifest.py     Manifest: chunk hashes, canonical encoding, file_id
  bitfield.py     Bitfield: compact have/need set, also the wire format
  storage.py      ChunkStore: .part file, positional I/O, hash-before-write
  scheduler.py    DownloadScheduler: chunk assignment, timeouts, strikes, endgame (no I/O)
  download.py     Download: drives one download using the scheduler
  ratelimit.py    TokenBucket: upload cap
  faults.py       Fault injection for demos (--corrupt-rate, --die-after)
  log.py          JSON-lines event log used by tests and benchmarks
bench/
  run_bench.py    Runs the evaluation scenarios in Docker -> results.csv
  plot.py         results.csv -> PNG charts
  netem.sh        Applies/clears tc netem packet loss inside a container
demo/
  kill_peer.sh    Robustness demo
  corrupt_peer.sh Integrity demo
docker/           Dockerfile, docker-compose.yml, container entrypoint
docs/             protocol.md, architecture.png (and the script that draws it)
tests/            Unit and integration tests
report/           Project report (PDF) and its LaTeX source
slides/           Presentation slides (PowerPoint and PDF)
PRD.md            Project requirements
```

## 10. Evaluation results

Measured with `bench/run_bench.py` on Docker Desktop (Apple Silicon, 10 cores): 200 MB random
file, 1 MiB chunks, every peer's upload capped at 10 MB/s, median of 3 runs. All 42 downloads
passed independent SHA-256 verification.

| ID | Scenario | Result |
|---|---|---|
| E1 | 1 / 2 / 4 seeders | 20.3 s / 10.4 s / 5.2 s. Four seeders are **3.86x** faster than one. |
| E2 | 4 seeders, 0% / 1% / 5% packet loss | 5.2 s / 5.4 s / 12.8 s. Slower as TCP retransmits, always complete and verified. |
| E3 | 4 seeders, one corrupting 20% of chunks | 6.6 s. 3 corrupt chunks detected in each run, the faulty peer dropped at its third, output identical. |
| E4 | 4 seeders, one killed about halfway (after serving 25 chunks) | 6.2 s, complete and verified. About 1 s slower than with four healthy seeders, in line with losing a quarter of the capacity for the second half. |
| E5 | 1 seeder, 3 downloaders started together | All three finish in **23.0 s** by trading chunks, against 60.2 s when each may use only the seeder (and 20 s for a single downloader alone). |
| E6 | Discovery latency | First peer seen 0.5 to 3.1 ms after the downloader's discovery socket opens, thanks to `DISCOVER`. Without it the worst case is one announce interval (2 s). |

![Speedup](bench/speedup.png)
![Packet loss](bench/loss.png)
![Kill-peer timeline](bench/timeline_kill.png)
![Swarm effect](bench/swarm.png)

## 11. Design notes and limitations

* **Timeouts measure silence.** A chunk request is abandoned after 5 seconds in which *no
  response data* arrives on its connection, not 5 seconds after it was sent. Requests queued behind
  a large chunk on a rate-limited link are therefore not mistaken for a dead peer. Unsolicited
  `HAVE` messages do not count, so a peer cannot stay alive by announcing without serving.
* **Resume re-hashes.** An interrupted download leaves `<name>.part`. On restart every chunk in
  it is hashed again and only verified chunks are kept, so no saved state has to be trusted.
* **Rarest-first is the default** piece selection (`--policy random` selects the simpler
  baseline). With only full seeders the two behave identically; with several downloaders
  rarest-first spreads rare chunks sooner.
* **Endgame mode.** When fewer than four chunks remain, idle connections request a duplicate of
  a chunk that is still in flight elsewhere; the first valid copy wins.
* **Single subnet only.** Broadcast does not cross routers, and there is no NAT traversal.
* **No encryption or authentication.** Hashes guarantee that the file is the one identified by
  its `file_id`, but anyone on the LAN can read the traffic and download what is shared.
* **A lone corrupting source cannot be worked around.** A chunk is never requested twice from
  the peer that corrupted it, so if that peer is the only source the download stops with a clear
  error after 30 seconds instead of retrying forever.
