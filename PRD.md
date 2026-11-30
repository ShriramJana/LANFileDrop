# PRD: LAN File Drop

**Course:** CS 4390 Computer Networks, Fall 2026 (Final Project, group)
**One-liner:** Peer-to-peer file sharing over a local network, with no server and no internet required. Every machine that has a chunk of the file becomes a source for it.

> This document is the spec. Build in the milestone order in §12, run the tests at each step, and treat §10 (annotation standard) as a hard requirement on every file. A third of the grade depends on code comments.

---

## 1. Background and grading context

The course requires a network application with communication between at least two network entities, plus three deliverables:

| Deliverable | Points | What it needs from the code |
|---|---|---|
| Well-annotated source code | 5 | Comments explain the *why*: algorithms, data structures, message formats, the role of each module |
| Project report (PDF) | 10 | Motivation, Goals, Design & Implementation (diagram, protocols, message formats, data structures/algorithms), Evaluation, Compile & Usage |
| Slides + 4-minute presentation | 5 | Goal, architecture overview, evaluation results |

The topic presentation committed the team to demoing **five things**:

1. **Peer discovery:** peers find each other with UDP broadcast and need no config.
2. **Parallel chunk download:** chunks come from several peers at once over TCP, and the file is reassembled from them.
3. **Integrity checking:** a corrupted chunk is detected by its hash and re-requested from a different peer.
4. **Robustness:** in a live demo, a peer is killed mid-download and the transfer still completes and verifies.
5. **Evaluation:** download time with 1, 2 and 4 source peers, plus behavior under packet loss.

Everything below exists to deliver those five items and produce material for the report and the slides.

---

## 2. Goals and non-goals

### Goals (must ship)
- G1. Zero-config discovery of peers on the same LAN subnet through UDP broadcast.
- G2. A custom application-layer protocol over TCP for manifests, chunk availability and chunk transfer.
- G3. Concurrent download from N peers, using a chunk scheduler that spreads requests across them.
- G4. Each chunk verified with SHA-256 against the manifest before it is written or served.
- G5. A downloader serves its verified chunks to other peers while it is still downloading.
- G6. Survives a peer dying mid-transfer: in-flight chunks are reassigned and the download completes.
- G7. Reproducible benchmark harness (1/2/4 seeders, 0/1/5% packet loss) that outputs a CSV and charts.
- G8. Clean CLI, a README a grader can follow, and thoroughly commented code.

### Stretch (only if time allows)
- S1. Resume a partial download after restart (persisted bitfield).
- S2. Simple terminal progress UI that shows which peer supplied each chunk.
- S3. Rarest-first piece selection (the baseline is random-among-available; see §6.3).

### Non-goals
- No NAT traversal, no WAN or internet operation, no DHT and no tracker.
- No encryption or authentication. Integrity comes from hashes. Peers are trusted to be on the LAN, and malicious-peer handling is limited to hash rejection and strikes.
- No GUI.
- No support for more than one subnet.

---

## 3. Tech decisions

| Decision | Choice | Rationale |
|---|---|---|
| Language | **Python 3.11+** | Fast to write and easy for a grader to run. The project is network-bound, so Python's speed is not a problem. |
| Concurrency | **asyncio** (one event loop per peer process) | Handles many concurrent TCP connections plus UDP cleanly without threads. |
| Dependencies | **Standard library only** for the app. `pytest` for tests; `matplotlib` for benchmark charts only. | A grader needs no installs beyond Python to run the app. |
| Discovery transport | UDP broadcast, port **50000** | Required by the topic. Connectionless, so loss is tolerable. |
| Transfer transport | TCP, ephemeral or configurable port (default **50001**) | Reliable, ordered delivery suits bulk data. |
| Hash | SHA-256 (`hashlib`) | Standard, and fast enough. |
| Multi-peer test env | **Docker Compose** bridge network | Each peer gets a real IP, so broadcast works, and `tc netem` can inject loss. Mirrors a real LAN on one laptop. |

If the team prefers another language, keep the protocol (§5) identical and adapt the rest.

---

## 4. Architecture

```
                        UDP broadcast :50000 (ANNOUNCE every 2 s)
   ┌──────────────┐  <───────────────────────────────────────────>  ┌──────────────┐
   │   Peer A     │                                                 │   Peer B     │
   │  (seeder)    │  <══════ TCP :50001  framed messages ═══════>   │ (downloader) │
   └──────────────┘                                                 └──────────────┘
          ^                                                                ^
          ║ TCP                                                       TCP  ║
          v                                                                v
   ┌──────────────┐                                                 ┌──────────────┐
   │   Peer C     │  <══════════════════════════════════════════>   │   Peer D     │
   └──────────────┘                                                 └──────────────┘
```

### 4.1 Components inside one peer process

```
lanfiledrop/
  cli.py          Parses commands and starts the Peer
  peer.py         Peer: owns the event loop and wires all components together
  discovery.py    DiscoveryService: UDP announce sender/listener → PeerTable
  peer_table.py   PeerTable: known peers, last_seen, advertised files, expiry
  protocol.py     Frame encoding/decoding and message type constants (§5.2)
  server.py       TransferServer: TCP listener that answers MANIFEST/BITFIELD/CHUNK requests
  client.py       PeerConnection: one outbound TCP connection to a remote peer, with request/response
  manifest.py     Manifest: build from file, serialize, compute file_id, verify
  storage.py      ChunkStore: preallocated .part file, positional writes/reads, Bitfield
  bitfield.py     Bitfield: compact have/need set with encode/decode
  scheduler.py    DownloadScheduler: assigns chunks to peers, timeouts, retries, strikes
  ratelimit.py    TokenBucket: optional upload cap used to emulate a constrained uplink
  faults.py       Fault injection for demos (--corrupt-rate, --die-after)
  log.py          Structured logging (JSON lines) used by the benchmarks
bench/
  run_bench.py    Orchestrates docker compose scenarios and collects timings → results.csv
  plot.py         results.csv → PNG charts for the report and slides
  netem.sh        Applies/clears tc netem loss inside containers
tests/            Unit and integration tests (§9)
docker/
  Dockerfile
  docker-compose.yml
README.md
PRD.md
```

### 4.2 Data flow for one download
1. `lanfd get <name>` starts a peer. Its DiscoveryService listens on UDP and also sends a `DISCOVER` broadcast so it does not wait for the next announce cycle.
2. The PeerTable fills with peers that advertise a file matching `<name>` or `<file_id>`.
3. The downloader opens a PeerConnection to one advertiser and sends `MANIFEST_REQ`. It checks `sha256(manifest_bytes) == file_id` and rejects the manifest if they differ.
4. ChunkStore preallocates `<name>.part` at the full size.
5. For each advertiser, the client opens a PeerConnection and sends `BITFIELD_REQ`. The DownloadScheduler records which peer has which chunks.
6. The scheduler runs one worker per peer. Each worker repeatedly asks the scheduler for a chunk that peer has and that is neither done nor in flight, sends `CHUNK_REQ` and awaits `CHUNK`.
7. Each received chunk is hashed. On a match it is written at `index * chunk_size`, marked in the Bitfield and becomes servable at once. On a mismatch it is discarded, the sending peer gets a strike and the chunk is requeued, excluding that peer.
8. The downloader now announces the file with a partial bitfield count, so other peers can pull from it.
9. When all chunks are present, the client verifies the whole file against the manifest, renames `.part` to the final name and keeps seeding until Ctrl-C (or exits, if `--exit-when-done` is set).

---

## 5. Application-layer protocol

### 5.1 Discovery (UDP, port 50000, broadcast to `255.255.255.255` or the subnet broadcast)

All discovery datagrams are UTF-8 JSON, each well under 1400 bytes so they fit in one Ethernet frame without IP fragmentation.

**ANNOUNCE**: sent every 2 s and also in reply to a DISCOVER
```json
{
  "v": 1,
  "type": "ANNOUNCE",
  "peer_id": "8f3c1a2e",
  "tcp_port": 50001,
  "files": [
    {"file_id": "<64 hex>", "name": "dataset.tar", "size": 209715200,
     "chunks_total": 200, "chunks_have": 200}
  ]
}
```

**DISCOVER**: sent once at startup to get immediate announces
```json
{"v": 1, "type": "DISCOVER", "peer_id": "b71d09aa"}
```

Rules:
- `peer_id` is 8 random hex characters generated at startup. A peer ignores its own datagrams.
- The peer's IP is taken from the datagram's source address and never from the payload.
- A peer entry expires if no ANNOUNCE arrives for **6 s** (3 missed intervals). Expiry is a hint only. The scheduler detects dead peers mainly through TCP errors and timeouts.
- Malformed JSON or an unknown `v` is logged and dropped. It never crashes the listener.
- If the files list would exceed about 1200 bytes, send several ANNOUNCE datagrams.

### 5.2 Transfer (TCP): framing

Each message is one frame:

```
+----------------+----------------------+-----------------------+
| hdr_len (4 B)  | header (hdr_len B)   | payload (0..N B)      |
| uint32, BE     | UTF-8 JSON           | raw bytes; length is  |
|                |                      | header["payload_len"] |
+----------------+----------------------+-----------------------+
```

- The header is always JSON and always carries `"type"`. It includes `"payload_len"` only when a binary payload follows; otherwise the payload length is 0.
- `hdr_len` is capped at 64 KiB and `payload_len` at `chunk_size`. A frame over these limits is a protocol error and closes the connection.
- Using JSON for control and raw bytes for data keeps headers readable in Wireshark and avoids base64 overhead on chunk data. The report should explain this choice.

### 5.3 Transfer messages

| Type | Direction | Header fields | Payload |
|---|---|---|---|
| `HELLO` | C→S first msg | `v`, `peer_id`, `tcp_port` | none |
| `HELLO_ACK` | S→C | `v`, `peer_id` | none |
| `MANIFEST_REQ` | C→S | `file_id` | none |
| `MANIFEST` | S→C | `file_id`, `payload_len` | manifest JSON bytes (§5.4) |
| `BITFIELD_REQ` | C→S | `file_id` | none |
| `BITFIELD` | S→C | `file_id`, `chunks_total`, `payload_len` | packed bitfield bytes, MSB-first |
| `CHUNK_REQ` | C→S | `file_id`, `index` | none |
| `CHUNK` | S→C | `file_id`, `index`, `payload_len` | raw chunk bytes |
| `HAVE` | S→C (unsolicited, optional) | `file_id`, `index` | none (tells a connected client a new chunk became available) |
| `ERROR` | either | `code`, `msg`, optional `ref_type` | none |

Error codes: `UNKNOWN_FILE`, `NO_CHUNK`, `BAD_REQUEST`, `VERSION`, `BUSY`.

Connection rules:
- Connections are persistent. The client pipelines up to **4 outstanding `CHUNK_REQ`s** per connection (configurable), which hides RTT. Responses can come in any order and are matched by `(file_id, index)`.
- Request timeout is **5 s** per chunk. Three consecutive timeouts or a socket error mark the peer dead for this download.
- Servers handle each client connection in its own asyncio task and allow at most 16 concurrent client connections (`BUSY` beyond that).

### 5.4 Manifest

```json
{
  "v": 1,
  "name": "dataset.tar",
  "size": 209715200,
  "chunk_size": 1048576,
  "hashes": ["<sha256 hex of chunk 0>", "..."]
}
```
- The manifest is serialized canonically with `json.dumps(obj, sort_keys=True, separators=(",", ":"))`.
- `file_id = sha256(canonical_manifest_bytes).hexdigest()`. Because the ID is a hash of the manifest, which itself holds every chunk hash, the downloader can fully verify a manifest that came from an untrusted peer.
- Default `chunk_size` is 1 MiB, configurable with `--chunk-size`. The last chunk may be shorter.

---

## 6. Key data structures and algorithms

### 6.1 PeerTable
`dict[peer_id → PeerInfo(ip, tcp_port, files: dict[file_id → FileAd], last_seen: float)]`. An expiry sweep runs every second. The table exposes `peers_with(file_id)`.

### 6.2 Bitfield
A `bytearray` of `ceil(n/8)` bytes with MSB-first bit order. Operations: `set(i)`, `has(i)`, `count()`, `missing()`, `to_bytes()` and `from_bytes(n, b)`. It is the same structure used on the wire (§5.3) and in the stretch resume file.

### 6.3 DownloadScheduler (the core algorithm; comment it heavily)
State:
- `done: Bitfield`
- `in_flight: dict[index → (peer_id, deadline)]`
- `peer_has: dict[peer_id → Bitfield]`
- `excluded: dict[index → set[peer_id]]` (peers that sent a bad copy)
- `strikes: dict[peer_id → int]`

`next_chunk(peer_id)`:
1. Candidates are chunks that are not done, not in flight, present in `peer_has[peer_id]` and not excluded for this peer.
2. **Baseline policy:** pick at random among the candidates, which spreads load and avoids every worker colliding on chunk 0. **Stretch (S3):** pick the candidate with the fewest holders (rarest-first) and break ties randomly.
3. **Endgame mode:** when the candidate set is empty but chunks are still in flight with other peers, and fewer than 4 chunks remain, issue a duplicate request for an in-flight chunk. The first valid copy wins and later copies are discarded. This prevents one slow peer from stalling the end of the download.

Events:
- `on_chunk_ok(i, peer)` sets `done`, clears `in_flight` and broadcasts `HAVE` to connected clients.
- `on_chunk_bad(i, peer)` adds a strike, adds the peer to `excluded[i]` and requeues the chunk. At **3 strikes** the peer is dropped for this download.
- `on_peer_dead(peer)` moves every `in_flight` entry for that peer back to the pending pool and removes the peer's workers.
- A watchdog task requeues in-flight entries that pass their deadline.

Termination: success when `done.count() == chunks_total`. Failure, reported clearly and not as a hang, when no live peer has a missing chunk for 30 s.

### 6.4 ChunkStore
- Preallocates the `.part` file at the full size.
- Writes go to `offset = index * chunk_size` through `os.pwrite`, or `seek` + `write` with a lock on non-POSIX systems.
- Reads for serving use `os.pread`.
- File I/O runs in `asyncio.to_thread` so it does not block the event loop.
- Seeding an existing file builds the manifest by streaming the file once and marks every chunk as present.

### 6.5 TokenBucket upload limiter
Optional `--upload-limit 10MB` caps a peer's total upload rate across all connections. **This flag is essential for the evaluation.** On one machine or a Docker bridge, links are effectively unlimited, so adding peers would show no speedup. Capping each peer's uplink reproduces the "one server is a bottleneck" scenario from the motivation slide.

---

## 7. CLI

```
lanfd seed <path> [--port 50001] [--upload-limit 10MB] [--chunk-size 1MB]
    Share a file. Builds the manifest, announces, serves until Ctrl-C.
    Prints file_id.

lanfd get <name|file_id> [--out DIR] [--max-peers 8] [--pipeline 4]
                         [--upload-limit ...] [--exit-when-done]
    Discover sources, download in parallel, verify, keep seeding.
    Prints live progress: % done, MB/s, chunks per source peer.

lanfd peers [--wait 3]
    Listen for announces and print discovered peers and their files.

Global flags:
  --bcast-addr ADDR   default 255.255.255.255
  --disc-port PORT    default 50000
  --log FILE          JSON-lines event log (used by bench)
  -v / --verbose

Fault-injection flags (demo/testing only):
  --corrupt-rate P    when serving, flip a byte in fraction P of chunks
  --die-after N       hard-exit (os._exit) after serving N chunks
```

Running it: `python -m lanfiledrop <command> ...`, with `pyproject.toml` exposing the `lanfd` entry point.

---

## 8. Evaluation plan (feeds report §4 and the slides)

All scenarios run with Docker Compose: N seeder containers plus 1 downloader on a bridge network. The test file is a 200 MB random file with 1 MiB chunks and `--upload-limit 10MB` on every seeder. Each data point is the median of 3 runs.

| ID | Scenario | Metric | Expected outcome |
|---|---|---|---|
| E1 | 1 / 2 / 4 seeders | download time, throughput | close to linear speedup (about 20 s, 10 s and 5 s) until another bottleneck appears |
| E2 | 4 seeders, 0% / 1% / 5% packet loss (netem on all) | download time | TCP retransmits slow the download as loss grows, but it always completes and verifies |
| E3 | 4 seeders, one with `--corrupt-rate 0.2` | # bad chunks detected, final hash OK | every bad chunk caught, offending peer struck out, output file identical (`sha256sum`) |
| E4 | 4 seeders, kill one at ~50% (`docker kill` or `--die-after`) | completes? added time | completes and verifies, with a time penalty roughly matching the lost capacity |
| E5 | Swarm effect: 1 seeder + 3 downloaders started together | per-peer completion time vs. 1 seeder → 3 sequential | downloaders feed each other, so total time is lower than with the seeder alone |
| E6 | Discovery latency | time from start to first peer seen | under 1 s with DISCOVER, under 2 s worst case without it |

`bench/run_bench.py` must:
- Bring up the compose topology for each scenario, run the downloader with `--exit-when-done --log`, and read the timings from the JSON log.
- Verify `sha256sum` of the output file on every run and record pass/fail.
- Append rows to `bench/results.csv`: `scenario,seeders,loss_pct,run,seconds,mb_per_s,bad_chunks,verified`.
- `bench/plot.py` outputs `speedup.png` (E1 bar chart), `loss.png` (E2) and `timeline_kill.png` (E4, chunks completed over time per source peer, which shows the dead peer's line stop while the others continue).

The robustness and integrity scenarios also have **manual demo scripts** (`demo/kill_peer.sh`, `demo/corrupt_peer.sh`) that run in a visible terminal layout for the presentation.

---

## 9. Testing requirements

**Unit tests** (`pytest`, no network):
- `protocol`: encoding and decoding round-trip for every message type; partial reads across frame boundaries; oversize header rejected.
- `manifest`: deterministic `file_id`; tampered manifest rejected; last-chunk sizing.
- `bitfield`: set/has/count/missing; wire round-trip; non-multiple-of-8 lengths.
- `scheduler`: never assigns a chunk the peer lacks; requeues on peer death; excludes the bad peer after a mismatch; strike-out at 3; endgame duplicates; terminates.
- `ratelimit`: throughput stays within ±10% of the cap over 2 s.

**Integration tests** (localhost, several peers inside one test process on different TCP ports, with discovery on a test broadcast address or injected through a stub PeerTable):
- 1 seeder → 1 downloader: file identical.
- 3 seeders → 1 downloader: chunks come from all 3 (assert from the log).
- A seeder with `--corrupt-rate 0.3`: output still identical and bad chunks counted.
- A seeder that dies after 20 chunks: output still identical.
- A downloader that serves a partial file: a second downloader gets chunks from it.

Target: all tests pass with `pytest -q` in under 60 s.

---

## 10. Code annotation standard (5 of 20 points; mandatory)

Every source file must have:
1. **A module docstring** stating what the module does, why it exists and how it fits the architecture in §4.
2. **A class docstring** for each class, covering its responsibility, key invariants and thread or async safety.
3. **A function docstring** on every non-trivial function, with arguments, return value, raised errors and *why* it is done this way.
4. **Inline comments that explain decisions**, not syntax. Examples:
   - `# Broadcast (not multicast) because the topic requires zero-config on a single subnet; multicast would need group joins and IGMP-aware switches.`
   - `# Pipeline 4 requests per connection: with 1 MiB chunks and ~1 ms LAN RTT this keeps the pipe full without hoarding chunks a faster peer could serve.`
   - `# Hash before write: a corrupted chunk must never become servable, or corruption would spread through the swarm.`
5. **Message-format comments:** `protocol.py` contains an ASCII diagram of the frame layout and a table of every message type, mirroring §5.
6. **Algorithm walkthrough:** `scheduler.py` opens with a prose description of the scheduling policy, endgame mode and failure handling.

Comments must stay accurate as code changes. Stale comments cost points.

---

## 11. README.md requirements (report §5 points to it)

1. What the project is (2 lines) and the team members.
2. Requirements: Python 3.11+; Docker for the multi-peer demo and benchmarks.
3. Quick start on one machine (two terminals): `seed` and then `get`.
4. Quick start on a real LAN (two laptops on the same Wi-Fi), with a note that some campus Wi-Fi blocks client-to-client broadcast and that a phone hotspot or wired switch avoids this.
5. Docker demo: `docker compose up`, then commands for each of the 5 demo items.
6. How to run tests and benchmarks and where outputs land.
7. CLI reference (copied from §7).
8. Troubleshooting: firewall prompts (macOS, Windows), ports in use, broadcast blocked.

---

## 12. Milestones (build order)

Each milestone ends with its tests passing and a commit.

| # | Milestone | Done when |
|---|---|---|
| M0 | Scaffold: package layout, `pyproject.toml`, `pytest` config, logging, CLI skeleton | `python -m lanfiledrop --help` works |
| M1 | `protocol.py`, `manifest.py`, `bitfield.py` and their unit tests | unit tests green |
| M2 | `storage.py` and `server.py`: a seeder serves MANIFEST, BITFIELD and CHUNK | a manual test with a tiny client script fetches a chunk |
| M3 | `client.py` and a single-peer download with verification | 1→1 integration test green |
| M4 | `discovery.py` and `peer_table.py`: ANNOUNCE, DISCOVER, expiry; `lanfd peers` | two local processes see each other |
| M5 | `scheduler.py`: multi-peer parallel download, pipelining, partial seeding, HAVE | 3→1 and partial-serving integration tests green |
| M6 | Robustness: timeouts, peer death, corruption strikes, endgame; `faults.py` | corruption and peer-death tests green |
| M7 | `ratelimit.py` and progress output | rate-limit test green; progress line looks good |
| M8 | Docker Compose, netem script, `bench/run_bench.py`, `bench/plot.py` | `results.csv` and three PNGs produced |
| M9 | Demo scripts, README, annotation pass over every file against §10 | a fresh clone works by following only the README |
| M10 | (Stretch) resume (S1), rarest-first (S3), TUI (S2) | optional |

---

## 13. Acceptance criteria (the whole project is done when...)

- [ ] On a Docker bridge network, `lanfd get` finds seeders with no addresses configured.
- [ ] With 4 seeders the log shows chunks received from all 4, and the output's SHA-256 matches the source file.
- [ ] With a corrupting seeder, bad chunks are logged as detected and re-fetched from another peer, and the final file is correct.
- [ ] Killing a seeder mid-download still yields a complete, verified file.
- [ ] The benchmarks produce E1–E4 results; 4 seeders are at least 2.5× faster than 1 under `--upload-limit`.
- [ ] `pytest -q` passes.
- [ ] Every module meets the §10 annotation standard.
- [ ] The README lets a grader run the project from a fresh clone.

---

## 14. Report and presentation support

The code should make the report easy to write. Keep these artifacts in `docs/`:
- `architecture.png`: component diagram based on §4 (draw.io or Mermaid export).
- `protocol.md`: §5 tidied for the report's message-format section.
- The benchmark charts from §8.

**Suggested 4-minute talk** (from the slide requirements):
1. **Goal** (~45 s): one server is a bottleneck; every machine with a chunk becomes a source.
2. **Design** (~90 s): the architecture diagram, UDP discovery vs. TCP transfer, the frame format and the scheduler in one sentence each.
3. **Evaluation** (~90 s): the speedup chart, the loss chart and the kill-peer timeline. Optionally a 20 s pre-recorded clip of the kill-peer demo instead of a risky live run.
4. **Wrap** (~15 s): what worked and one limitation (single subnet, no encryption).

---

## 15. Risks

| Risk | Mitigation |
|---|---|
| Campus Wi-Fi blocks broadcast or client isolation | Demo on Docker or a phone hotspot; document `--bcast-addr` |
| No visible speedup on one machine | `--upload-limit` per peer (§6.5) |
| `tc netem` needs NET_ADMIN | Add `cap_add: [NET_ADMIN]` in compose |
| Live demo fails in class | Pre-record the demo; keep the live run as a bonus |
| macOS/Windows firewall prompts | Covered in the README troubleshooting section |
| Asyncio blocking on disk I/O | `asyncio.to_thread` for all file operations |
