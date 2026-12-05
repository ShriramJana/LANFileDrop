# LAN File Drop protocol specification

LAN File Drop uses two protocols, each on the transport that suits its job.

| Purpose | Transport | Port | Encoding |
|---|---|---|---|
| Discovery: who is on the LAN and what do they share? | UDP broadcast | 50000 | one JSON object per datagram |
| Transfer: manifests, chunk availability, chunk data | TCP | 50001 (announced; any port works) | length-prefixed frames, JSON header + raw payload |

**Why UDP for discovery.** A new peer does not know anyone's address, and only
broadcast can reach unknown hosts; broadcast exists only for UDP. Loss does
not matter because every announcement is repeated two seconds later.

**Why TCP for transfer.** File data must arrive complete and in order. TCP
provides retransmission, ordering, flow control and congestion control, so
the application only has to add integrity checking against *wrong* data
(SHA-256), not against *lost* data.

---

## 1. Discovery (UDP, port 50000)

Every datagram is a UTF-8 JSON object sent to the broadcast address
(`255.255.255.255` by default). Datagrams are kept under about 1200 bytes so
that they fit in a single Ethernet frame and are never IP-fragmented.

### ANNOUNCE

Sent every 2 seconds, and immediately whenever a `DISCOVER` is heard.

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

| Field | Meaning |
|---|---|
| `v` | Discovery protocol version (1). Datagrams with another version are dropped. |
| `peer_id` | 8 random hex characters chosen at startup. |
| `tcp_port` | Port of the sender's transfer server. |
| `files[].file_id` | SHA-256 of the file's manifest (section 3). |
| `files[].chunks_have` | Chunks the sender holds *right now*; less than `chunks_total` for a peer that is still downloading. |

### DISCOVER

Sent once when a peer starts, so that it learns about existing peers within
one round trip instead of waiting for their next periodic announcement.

```json
{"v": 1, "type": "DISCOVER", "peer_id": "b71d09aa"}
```

### Rules

1. The sender's IP address is taken from the datagram's **source address**,
   never from the payload.
2. A peer ignores datagrams that carry its own `peer_id` (broadcasts are
   delivered back to the sender).
3. A peer is forgotten if no `ANNOUNCE` arrives for **6 seconds** (three
   missed intervals). This is only a hint for choosing peers: a running
   download detects a dead peer through its TCP connection.
4. Malformed JSON, an unknown version or invalid fields cause the datagram to
   be dropped. Nothing received on this port can crash the listener.
5. If the file list does not fit in one datagram it is split across several
   `ANNOUNCE` datagrams; receivers merge them.
6. The reply to `DISCOVER` is itself a broadcast, so every peer's table is
   refreshed and several peers on one host all receive it.

---

## 2. Transfer (TCP)

### 2.1 Frame format

TCP delivers a byte stream without message boundaries, so each message is
framed:

```
+----------------+----------------------+-----------------------+
| hdr_len (4 B)  | header (hdr_len B)   | payload (0..N B)      |
| uint32, BE     | UTF-8 JSON object    | raw bytes; length is  |
|                |                      | header["payload_len"] |
+----------------+----------------------+-----------------------+
```

* The header is always a JSON object containing `"type"`.
* `"payload_len"` appears only when a payload follows; otherwise the payload
  is empty.
* `hdr_len` is limited to 64 KiB. `payload_len` is limited to the chunk size
  (to 16 MiB before the chunk size is known). A frame over either limit is a
  protocol error and the connection is closed.

**Why a JSON header and a raw payload.** Control information stays readable
in a packet capture and easy to extend, while chunk data avoids the 33% size
overhead and the CPU cost of base64, which embedding binary data in JSON
would require.

### 2.2 Messages

C is the side that opened the connection, S the side that accepted it.

| Type | Direction | Header fields | Payload |
|---|---|---|---|
| `HELLO` | C→S, first message | `v`, `peer_id`, `tcp_port` | none |
| `HELLO_ACK` | S→C | `v`, `peer_id` | none |
| `MANIFEST_REQ` | C→S | `file_id` | none |
| `MANIFEST` | S→C | `file_id`, `payload_len` | canonical manifest JSON (section 3) |
| `BITFIELD_REQ` | C→S | `file_id` | none |
| `BITFIELD` | S→C | `file_id`, `chunks_total`, `payload_len` | packed bits, MSB-first |
| `CHUNK_REQ` | C→S | `file_id`, `index` | none |
| `CHUNK` | S→C | `file_id`, `index`, `payload_len` | raw chunk bytes |
| `HAVE` | S→C, unsolicited | `file_id`, `index` | none |
| `ERROR` | S→C | `code`, `msg`, optional `ref_type`, `file_id`, `index` | none |

Error codes:

| Code | Meaning |
|---|---|
| `UNKNOWN_FILE` | The server does not share this `file_id`. |
| `NO_CHUNK` | The server shares the file but does not hold this chunk. |
| `BAD_REQUEST` | Malformed or unexpected message, after which the connection is closed; or a chunk index out of range, after which it stays open. |
| `VERSION` | Protocol version mismatch in `HELLO`. |
| `BUSY` | The server already has 16 client connections. |

An `ERROR` that answers a request echoes the request's type in `ref_type`
and its `file_id` / `index`. Because requests are pipelined, the client
needs these to know which outstanding request failed.

**Bitfield encoding.** `ceil(chunks_total / 8)` bytes; chunk 0 is the most
significant bit of byte 0. Unused bits in the last byte are zero.

**HAVE.** After a client sends `BITFIELD_REQ` for a file, the server pushes
`HAVE` each time it acquires another chunk of that file. This keeps the
client's view current while the server is itself still downloading.

### 2.3 Connection rules

* Connections are persistent and carry any number of requests.
* A client keeps up to **4** `CHUNK_REQ`s outstanding per connection
  (pipelining), so the server never idles for a round trip.
* Responses are matched to requests by `(type, file_id, index)`, not by
  order.
* A request times out after **5 seconds in which no response data arrives**
  on its connection (a complete frame, or a 64 KiB slice of a chunk in
  transit; unsolicited `HAVE` messages do not count). When that happens all
  of the peer's outstanding requests are reassigned. Three consecutive
  timeouts, or any socket error, mark the peer dead for the current download.
* A server handles each client in its own task and accepts at most 16
  clients; additional ones receive `ERROR BUSY`.

### 2.4 Typical exchange

All of these messages may share one connection, as drawn here. The
implementation in this repository fetches the manifest over a short
connection of its own and then opens one long-lived connection per source.

```
downloader (C)                                    seeder (S)
     | ---- HELLO {v, peer_id, tcp_port} ------------> |
     | <--- HELLO_ACK {v, peer_id} ------------------- |
     | ---- MANIFEST_REQ {file_id} ------------------> |
     | <--- MANIFEST {file_id} + manifest bytes ------ |   verify: sha256(bytes) == file_id
     | ---- BITFIELD_REQ {file_id} ------------------> |
     | <--- BITFIELD {chunks_total} + bits ----------- |
     | ---- CHUNK_REQ {index: 17} -------------------> |
     | ---- CHUNK_REQ {index: 4} --------------------> |   pipelined
     | <--- CHUNK {index: 17} + 1 MiB ---------------- |   verify: sha256(chunk) == hashes[17]
     | <--- CHUNK {index: 4} + 1 MiB ----------------- |
     | <--- HAVE {index: 9} -------------------------- |   (only if S is still downloading)
```

---

## 3. Manifest and file identity

```json
{
  "v": 1,
  "name": "dataset.tar",
  "size": 209715200,
  "chunk_size": 1048576,
  "hashes": ["<sha256 hex of chunk 0>", "<sha256 hex of chunk 1>", "..."]
}
```

* The manifest is serialized canonically: keys sorted, no whitespace
  (`json.dumps(obj, sort_keys=True, separators=(",", ":"))`).
* `file_id = sha256(canonical manifest bytes)`, as lowercase hex.
* The default chunk size is 1 MiB; the last chunk may be shorter.

Because the identifier is the hash of the manifest, and the manifest holds
the hash of every chunk, a downloader that knows only the `file_id` can
verify everything it receives from peers it has no reason to trust:

```
file_id  --verifies-->  manifest  --verifies-->  each chunk
```

A manifest that does not hash to the requested `file_id` is rejected, and a
chunk that does not hash to its manifest entry is discarded and requested
again from a different peer.
