"""LAN File Drop: serverless peer-to-peer file sharing for a single LAN.

Every process running this package is a *peer*. A peer announces the files it
holds with UDP broadcast (``discovery``), serves verified chunks of them over
TCP (``server``), and can download a file from many peers at once
(``download`` + ``scheduler``). There is no tracker and no central server:
any machine that holds at least one verified chunk is a source for it.

Module map (see README.md for the full architecture):

    cli         command-line entry point (``lanfd seed | get | peers``)
    peer        wires all components of one peer process together
    discovery   UDP broadcast ANNOUNCE / DISCOVER
    peer_table  what we currently know about other peers
    protocol    TCP frame format and message types
    server      answers MANIFEST / BITFIELD / CHUNK requests
    client      one outbound TCP connection with pipelined requests
    manifest    file description: chunk hashes and the content-derived file_id
    bitfield    compact "which chunks do I have" set
    storage     chunk-addressed file I/O with hash verification
    scheduler   decides which chunk to request from which peer
    download    runs one download: workers, watchdog, peer admission
    ratelimit   token-bucket upload cap
    faults      deliberate corruption / crash injection for demos and tests
    log         JSON-lines event log consumed by the benchmarks
"""

__version__ = "1.0.0"
