"""Unit tests for PeerTable: updates, expiry, lookups. Uses a fake clock."""

from lanfiledrop.peer_table import PeerTable

FID_A = "a" * 64
FID_B = "b" * 64


class FakeClock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


def ad(file_id=FID_A, name="data.bin", have=10, total=10, size=1000):
    return {"file_id": file_id, "name": name, "size": size, "chunks_total": total, "chunks_have": have}


def test_update_reports_new_peers_once():
    table = PeerTable()
    assert table.update("p1", "10.0.0.1", 50001, [ad()]) is True
    assert table.update("p1", "10.0.0.1", 50001, [ad()]) is False
    assert [p.peer_id for p in table.peers()] == ["p1"]


def test_peer_expires_after_three_missed_announces():
    clock = FakeClock()
    table = PeerTable(ttl=6.0, clock=clock)
    table.update("p1", "10.0.0.1", 50001, [ad()])
    clock.now += 5.9
    assert table.expire() == []
    clock.now += 0.2
    assert table.expire() == ["p1"]
    assert table.peers() == []


def test_announce_refreshes_expiry_and_address():
    clock = FakeClock()
    table = PeerTable(ttl=6.0, clock=clock)
    table.update("p1", "10.0.0.1", 50001, [ad()])
    clock.now += 5
    table.update("p1", "10.0.0.9", 50002, [ad()])  # peer moved; newest datagram wins
    clock.now += 5
    assert table.expire() == []
    peer = table.get("p1")
    assert (peer.ip, peer.tcp_port) == ("10.0.0.9", 50002)


def test_file_ads_merge_across_datagrams_and_age_out_individually():
    clock = FakeClock()
    table = PeerTable(ttl=6.0, clock=clock)
    table.update("p1", "10.0.0.1", 50001, [ad(FID_A)])
    table.update("p1", "10.0.0.1", 50001, [ad(FID_B, name="other.bin")])  # second datagram of a split list
    assert set(table.get("p1").files) == {FID_A, FID_B}
    clock.now += 4
    table.update("p1", "10.0.0.1", 50001, [ad(FID_A)])  # only A is still shared
    clock.now += 4
    table.expire()
    assert set(table.get("p1").files) == {FID_A}


def test_peers_with_orders_fullest_first():
    table = PeerTable()
    table.update("leech", "10.0.0.2", 50001, [ad(have=2)])
    table.update("seed", "10.0.0.1", 50001, [ad(have=10)])
    table.update("other", "10.0.0.3", 50001, [ad(FID_B)])
    assert [p.peer_id for p in table.peers_with(FID_A)] == ["seed", "leech"]


def test_find_files_by_name_id_and_prefix():
    table = PeerTable()
    table.update("p1", "10.0.0.1", 50001, [ad(FID_A, "data.bin"), ad(FID_B, "other.bin")])
    table.update("p2", "10.0.0.2", 50001, [ad(FID_A, "data.bin")])
    assert set(table.find_files("data.bin")) == {FID_A}
    assert set(table.find_files(FID_B)) == {FID_B}
    assert set(table.find_files("b" * 8)) == {FID_B}
    assert table.find_files("b" * 7) == {}      # too short to be a prefix
    assert table.find_files("missing") == {}


def test_same_name_different_content_is_ambiguous():
    table = PeerTable()
    table.update("p1", "10.0.0.1", 50001, [ad(FID_A, "data.bin")])
    table.update("p2", "10.0.0.2", 50001, [ad(FID_B, "data.bin")])
    assert set(table.find_files("data.bin")) == {FID_A, FID_B}


def test_malformed_ads_are_skipped():
    table = PeerTable()
    bad = [
        "not a dict",
        {"file_id": "short", "name": "x", "size": 1, "chunks_total": 1, "chunks_have": 1},
        {"file_id": FID_A, "name": 5, "size": 1, "chunks_total": 1, "chunks_have": 1},
        {"file_id": FID_A, "name": "x", "size": -1, "chunks_total": 1, "chunks_have": 1},
        {"file_id": FID_A, "name": "x", "size": 1, "chunks_total": "1", "chunks_have": 1},
    ]
    table.update("p1", "10.0.0.1", 50001, bad + [ad(FID_B)])
    assert set(table.get("p1").files) == {FID_B}
