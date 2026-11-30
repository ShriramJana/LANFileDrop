"""Tests for DiscoveryService.

Message handling is tested by calling the datagram callback directly with a
fake transport, which is deterministic on any machine. One additional test
uses real UDP broadcast and is skipped where the network does not allow it.
"""

import asyncio
import json
import select
import socket

import pytest

from lanfiledrop.discovery import MAX_DATAGRAM, DiscoveryService
from lanfiledrop.log import EventLog
from lanfiledrop.peer_table import PeerTable
from helpers import run

FID = "c" * 64


class FakeTransport:
    """Records datagrams instead of sending them."""

    def __init__(self):
        self.sent = []

    def sendto(self, data, addr):
        self.sent.append((json.loads(data), addr))

    def close(self):
        pass


def make_service(files=None, **kwargs):
    table = PeerTable()
    events = EventLog(keep=True)
    service = DiscoveryService("me000000", table, tcp_port=50001, get_files=lambda: files or [],
                               events=events, **kwargs)
    service._transport = FakeTransport()
    return service, table, events


def announce(peer_id="other000", port=50001, files=None, v=1):
    return json.dumps({"v": v, "type": "ANNOUNCE", "peer_id": peer_id, "tcp_port": port,
                       "files": files if files is not None else [file_ad()]}).encode()


def file_ad(file_id=FID, name="data.bin"):
    return {"file_id": file_id, "name": name, "size": 100, "chunks_total": 4, "chunks_have": 4}


def test_announce_populates_table_with_source_address():
    service, table, events = make_service()
    # The payload cannot influence the recorded IP: it comes from the datagram.
    service.datagram_received(announce(), ("192.168.1.77", 50000))
    peer = table.get("other000")
    assert (peer.ip, peer.tcp_port) == ("192.168.1.77", 50001)
    assert FID in peer.files
    assert events.count("peer_discovered") == 1
    service.datagram_received(announce(), ("192.168.1.77", 50000))
    assert events.count("peer_discovered") == 1  # only the first sighting


def test_own_datagrams_are_ignored():
    service, table, _ = make_service()
    service.datagram_received(announce(peer_id="me000000"), ("192.168.1.5", 50000))
    assert table.peers() == []


def test_discover_triggers_immediate_broadcast_announce():
    service, _, _ = make_service(files=[file_ad()])
    service.datagram_received(json.dumps({"v": 1, "type": "DISCOVER", "peer_id": "new00000"}).encode(),
                              ("192.168.1.9", 50000))
    assert len(service._transport.sent) == 1
    message, dest = service._transport.sent[0]
    assert message["type"] == "ANNOUNCE" and message["peer_id"] == "me000000"
    assert message["tcp_port"] == 50001 and message["files"] == [file_ad()]
    assert dest == ("255.255.255.255", 50000)


def test_listen_only_service_never_announces():
    service, table, _ = make_service(announce=False)
    service.datagram_received(json.dumps({"v": 1, "type": "DISCOVER", "peer_id": "new00000"}).encode(),
                              ("192.168.1.9", 50000))
    assert service._transport.sent == []
    service.datagram_received(announce(), ("192.168.1.77", 50000))
    assert table.get("other000") is not None  # but it still listens


@pytest.mark.parametrize("data", [
    b"",
    b"\xff\xfe not utf8",
    b"{not json",
    b"[1, 2, 3]",
    b'"just a string"',
    announce(v=2),
    json.dumps({"v": 1, "type": "ANNOUNCE"}).encode(),
    json.dumps({"v": 1, "type": "ANNOUNCE", "peer_id": 7, "tcp_port": 1, "files": []}).encode(),
    announce(port=0),
    announce(port=70000),
    json.dumps({"v": 1, "type": "ANNOUNCE", "peer_id": "x", "tcp_port": "50001", "files": []}).encode(),
    json.dumps({"v": 1, "type": "ANNOUNCE", "peer_id": "x", "tcp_port": 50001, "files": "nope"}).encode(),
    json.dumps({"v": 1, "type": "MYSTERY", "peer_id": "x"}).encode(),
])
def test_malformed_datagrams_are_dropped_without_crashing(data):
    service, table, _ = make_service()
    service.datagram_received(data, ("192.168.1.66", 50000))
    assert table.peers() == []


def test_long_file_list_is_split_into_small_datagrams():
    files = [file_ad(file_id=f"{i:064x}", name=f"file-number-{i}.bin") for i in range(40)]
    service, _, _ = make_service(files=files)
    messages = service.build_announces()
    assert len(messages) > 1
    for message in messages:
        assert len(json.dumps(message, separators=(",", ":")).encode()) <= MAX_DATAGRAM
    assert [f for m in messages for f in m["files"]] == files  # nothing lost or duplicated


def test_peer_without_files_still_announces_itself():
    service, _, _ = make_service()
    assert [m["files"] for m in service.build_announces()] == [[]]


def _broadcast_usable(port: int) -> bool:
    """Probe whether a broadcast sent from this host reaches a second local socket."""
    def bound():
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        s.bind(("", port))
        return s

    a = b = None
    try:
        a, b = bound(), bound()
        a.sendto(b"probe", ("255.255.255.255", port))
        return bool(select.select([b], [], [], 0.5)[0])
    except OSError:
        return False
    finally:
        for s in (a, b):
            if s is not None:
                s.close()


def test_two_services_find_each_other_over_real_broadcast():
    port = 50917  # not the default, so a peer running on this machine does not interfere
    if not _broadcast_usable(port):
        pytest.skip("UDP broadcast is not available on this network")

    async def go():
        table_a, table_b = PeerTable(), PeerTable()
        events_b = EventLog(keep=True)
        a = DiscoveryService("aaaaaaaa", table_a, tcp_port=40001, get_files=lambda: [file_ad()], port=port)
        b = DiscoveryService("bbbbbbbb", table_b, tcp_port=40002, port=port, events=events_b)
        await a.start()
        await b.start()  # b's DISCOVER should draw an immediate ANNOUNCE from a
        try:
            for _ in range(100):
                if table_b.get("aaaaaaaa") and table_a.get("bbbbbbbb"):
                    break
                await asyncio.sleep(0.02)
            assert table_b.get("aaaaaaaa").tcp_port == 40001
            assert set(table_b.find_files("data.bin")) == {FID}
            assert table_a.get("bbbbbbbb").tcp_port == 40002
            # DISCOVER makes this far quicker than the 2 s announce interval.
            first = next(e for e in events_b.records if e["event"] == "peer_discovered")
            assert first["elapsed"] < 1.0
        finally:
            await a.stop()
            await b.stop()

    run(go())
