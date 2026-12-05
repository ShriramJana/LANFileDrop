"""Unit tests for DownloadScheduler. Pure logic: no sockets, fake clock."""

import random

import pytest

from lanfiledrop.bitfield import Bitfield
from lanfiledrop.scheduler import (ENDGAME_THRESHOLD, MAX_STRIKES, MAX_TIMEOUTS, DownloadScheduler)


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


def bits(n, indices):
    bf = Bitfield(n)
    for i in indices:
        bf.set(i)
    return bf


def make(n=20, policy="random", **kwargs):
    clock = FakeClock()
    sched = DownloadScheduler(n, policy=policy, rng=random.Random(3), clock=clock, request_timeout=5.0, **kwargs)
    return sched, clock


def drain(sched, peer):
    """Ask for chunks until the scheduler has nothing more for this peer."""
    got = []
    while (i := sched.next_chunk(peer)) is not None:
        got.append(i)
    return got


def assert_partition(sched):
    """Every chunk is in exactly one of: done, in flight, pending."""
    done = {i for i in range(sched.num_chunks) if sched.done.has(i)}
    flying = set(sched.in_flight)
    pending = set(sched._pending)
    assert done | flying | pending == set(range(sched.num_chunks))
    assert not (done & flying) and not (done & pending) and not (flying & pending)


# --- candidate selection ---------------------------------------------------

def test_never_assigns_a_chunk_the_peer_lacks():
    sched, _ = make(20)
    sched.add_peer("A", bits(20, [1, 5, 9]))
    assert sorted(drain(sched, "A")) == [1, 5, 9]


def test_never_assigns_done_or_in_flight_chunks():
    sched, _ = make(20, done=bits(20, range(10)))
    sched.add_peer("A", Bitfield.full(20))
    sched.add_peer("B", Bitfield.full(20))
    first = [sched.next_chunk("A") for _ in range(5)]
    assert all(10 <= i < 20 for i in first) and len(set(first)) == 5
    rest = [sched.next_chunk("B") for _ in range(5)]
    assert set(first).isdisjoint(rest) and all(10 <= i < 20 for i in rest)
    assert_partition(sched)


def test_unknown_peer_gets_nothing():
    sched, _ = make()
    assert sched.next_chunk("ghost") is None


def test_random_policy_is_not_sequential():
    sched, _ = make(100)
    sched.add_peer("A", Bitfield.full(100))
    order = [sched.next_chunk("A") for _ in range(20)]
    assert order != sorted(order)


def test_rarest_first_prefers_chunks_with_fewest_holders():
    sched, _ = make(10, policy="rarest")
    sched.add_peer("seed", Bitfield.full(10))
    sched.add_peer("B", bits(10, range(0, 7)))
    sched.add_peer("C", bits(10, range(0, 7)))
    # Chunks 7, 8, 9 exist only on the seeder, so it is asked for those first.
    assert sorted(sched.next_chunk("seed") for _ in range(3)) == [7, 8, 9]


def test_have_makes_a_chunk_assignable_and_counts_for_rarity():
    sched, _ = make(4, policy="rarest")
    sched.add_peer("A", Bitfield(4))
    assert sched.next_chunk("A") is None
    sched.peer_have("A", 2)
    assert sched.next_chunk("A") == 2


def test_add_peer_rejects_wrong_size_and_duplicates():
    sched, _ = make(20)
    assert sched.add_peer("A", Bitfield.full(19)) is False
    assert sched.add_peer("A", Bitfield.full(20)) is True
    assert sched.add_peer("A", Bitfield.full(20)) is False


# --- success ---------------------------------------------------------------

def test_terminates_when_all_chunks_ok():
    sched, _ = make(12)
    sched.add_peer("A", Bitfield.full(12))
    sched.add_peer("B", Bitfield.full(12))
    turn = 0
    while not sched.finished:
        peer = "AB"[turn % 2]
        turn += 1
        index = sched.next_chunk(peer)
        if index is not None:
            sched.on_chunk_ok(index, peer)
        assert_partition(sched)
        assert turn < 100
    assert sched.remaining == 0 and not sched.in_flight


def test_resume_starts_from_existing_chunks():
    sched, _ = make(8, done=bits(8, [0, 1, 2, 3]))
    assert sched.remaining == 4
    sched.add_peer("A", Bitfield.full(8))
    assert sorted(drain(sched, "A")) == [4, 5, 6, 7]


# --- corruption ------------------------------------------------------------

def test_bad_chunk_is_requeued_and_excludes_the_sender():
    sched, _ = make(3)
    sched.add_peer("A", bits(3, [0]))
    sched.add_peer("B", bits(3, [0]))
    assert sched.next_chunk("A") == 0
    assert sched.on_chunk_bad(0, "A") is False
    assert sched.strikes["A"] == 1
    assert sched.next_chunk("A") is None   # never retried from the peer that corrupted it
    assert sched.next_chunk("B") == 0      # a different peer gets the retry
    assert_partition(sched)


def test_strike_out_at_three_bad_chunks():
    sched, _ = make(20)
    sched.add_peer("A", Bitfield.full(20))
    for strike in range(1, MAX_STRIKES + 1):
        index = sched.next_chunk("A")
        dropped = sched.on_chunk_bad(index, "A")
        assert dropped is (strike == MAX_STRIKES)
    assert not sched.is_live("A")
    assert "corrupt" in sched.dead["A"]
    assert sched.next_chunk("A") is None
    assert sched.add_peer("A", Bitfield.full(20)) is False  # stays banned for this download


def test_stuck_when_only_source_is_excluded():
    sched, _ = make(1)
    sched.add_peer("A", Bitfield.full(1))
    assert sched.can_progress()
    sched.on_chunk_bad(sched.next_chunk("A"), "A")
    assert not sched.can_progress()  # the driver turns this into a clear error


# --- peer death ------------------------------------------------------------

def test_requeues_in_flight_chunks_on_peer_death():
    sched, _ = make(20)
    sched.add_peer("A", Bitfield.full(20))
    sched.add_peer("B", Bitfield.full(20))
    held = [sched.next_chunk("A") for _ in range(4)]
    assert sched.on_peer_dead("A", "connection reset") == sorted(held)
    assert not sched.in_flight
    assert sched.next_chunk("A") is None
    assert set(held) <= set(drain(sched, "B"))  # B can now pick them up
    assert_partition(sched)


def test_peer_death_is_idempotent():
    sched, _ = make(5)
    sched.add_peer("A", Bitfield.full(5))
    sched.next_chunk("A")
    assert len(sched.on_peer_dead("A")) == 1
    assert sched.on_peer_dead("A") == []


def test_no_chunk_reply_corrects_bitfield_without_a_strike():
    sched, _ = make(2)
    sched.add_peer("A", Bitfield.full(2))
    index = sched.next_chunk("A")
    sched.peer_lacks("A", index)
    assert "A" not in sched.strikes and sched.is_live("A")
    assert sched.next_chunk("A") == 1 - index  # only the other chunk remains for A
    assert_partition(sched)


# --- timeouts --------------------------------------------------------------

def test_silent_request_expires_and_is_requeued():
    sched, clock = make(20)
    sched.add_peer("A", Bitfield.full(20))
    held = {sched.next_chunk("A") for _ in range(4)}
    clock.now = 4.9
    assert sched.expire() == ([], [])
    clock.now = 5.1
    expired, dead = sched.expire()
    assert {i for i, _ in expired} == held and dead == []
    assert not sched.in_flight
    assert_partition(sched)


def test_activity_extends_deadlines():
    sched, clock = make(20)
    sched.add_peer("A", Bitfield.full(20))
    sched.next_chunk("A")
    for t in (4.0, 8.0, 12.0):  # bytes keep arriving: slow, not dead
        clock.now = t
        sched.touch("A")
        assert sched.expire() == ([], [])
    clock.now = 17.1
    assert len(sched.expire()[0]) == 1


def test_three_consecutive_timeouts_kill_the_peer():
    sched, clock = make(40)
    sched.add_peer("A", Bitfield.full(40))
    for round_no in range(1, MAX_TIMEOUTS + 1):
        for _ in range(4):
            sched.next_chunk("A")  # a full pipeline expiring together counts once
        clock.now += 5.1
        _, dead = sched.expire()
        assert dead == (["A"] if round_no == MAX_TIMEOUTS else [])
    assert not sched.is_live("A") and "timeouts" in sched.dead["A"]


def test_a_successful_chunk_resets_the_timeout_count():
    sched, clock = make(40)
    sched.add_peer("A", Bitfield.full(40))
    for _ in range(MAX_TIMEOUTS - 1):
        sched.next_chunk("A")
        clock.now += 5.1
        sched.expire()
    sched.on_chunk_ok(sched.next_chunk("A"), "A")
    sched.next_chunk("A")
    clock.now += 5.1
    assert sched.expire()[1] == []  # count restarted, so still alive
    assert sched.is_live("A")


# --- endgame ---------------------------------------------------------------

def finish_all_but(sched, peer, keep):
    """Complete chunks via ``peer`` until exactly ``keep`` remain in flight with it."""
    held = drain(sched, peer)
    for index in held[:-keep]:
        sched.on_chunk_ok(index, peer)
    return held[-keep:]


def test_endgame_duplicates_in_flight_chunks_near_the_end():
    sched, _ = make(10)
    sched.add_peer("slow", Bitfield.full(10))
    sched.add_peer("fast", Bitfield.full(10))
    last = finish_all_but(sched, "slow", ENDGAME_THRESHOLD - 1)
    dup = sched.next_chunk("fast")
    assert dup in last
    assert set(sched.in_flight[dup]) == {"slow", "fast"}
    # First valid copy wins; the loser is reported so its request can be dropped.
    assert sched.on_chunk_ok(dup, "fast") == ["slow"]
    assert sched.done.has(dup) and dup not in sched.in_flight
    assert_partition(sched)


def test_no_endgame_while_many_chunks_remain():
    sched, _ = make(10)
    sched.add_peer("slow", Bitfield.full(10))
    sched.add_peer("fast", Bitfield.full(10))
    finish_all_but(sched, "slow", ENDGAME_THRESHOLD)
    assert sched.next_chunk("fast") is None


def test_endgame_issues_at_most_one_duplicate_per_chunk():
    sched, _ = make(5)
    for peer in ("A", "B", "C"):
        sched.add_peer(peer, Bitfield.full(5))
    (last,) = finish_all_but(sched, "A", 1)
    assert sched.next_chunk("B") == last
    assert sched.next_chunk("C") is None   # two holders already
    assert sched.next_chunk("B") is None   # and never twice to the same peer


def test_endgame_respects_exclusion():
    sched, _ = make(2)
    sched.add_peer("A", Bitfield.full(2))
    sched.add_peer("B", Bitfield.full(2))
    first = sched.next_chunk("B")
    sched.on_chunk_bad(first, "B")          # B corrupted this chunk
    assert sched.next_chunk("A") == first   # A takes it
    other = sched.next_chunk("B")
    assert other == 1 - first
    sched.on_chunk_ok(other, "B")
    assert sched.next_chunk("B") is None    # B may not duplicate the chunk it corrupted


def test_late_duplicate_after_completion_is_harmless():
    sched, _ = make(1)
    sched.add_peer("A", Bitfield.full(1))
    sched.add_peer("B", Bitfield.full(1))
    sched.next_chunk("A")
    sched.next_chunk("B")
    assert sched.on_chunk_ok(0, "A") == ["B"]
    assert sched.on_chunk_ok(0, "B") == []
    assert sched.finished
    assert_partition(sched)


# --- misc ------------------------------------------------------------------

def test_can_progress_reflects_available_sources():
    sched, _ = make(4)
    assert not sched.can_progress()            # no peers at all
    sched.add_peer("A", bits(4, [0, 1]))
    assert sched.can_progress()
    for index in drain(sched, "A"):
        sched.on_chunk_ok(index, "A")
    assert not sched.can_progress()            # chunks 2, 3 exist nowhere
    sched.peer_have("A", 2)
    assert sched.can_progress()


def test_unknown_policy_rejected():
    with pytest.raises(ValueError):
        DownloadScheduler(4, policy="sequential")


def test_one_silence_gives_up_all_of_a_peers_requests_and_counts_once():
    sched, clock = make(20)
    sched.add_peer("A", Bitfield.full(20))
    first = sched.next_chunk("A")           # deadline 5.0
    clock.now = 3.0
    second = sched.next_chunk("A")          # deadline 8.0: issued later, no data in between
    clock.now = 5.1
    expired, dead = sched.expire()
    assert {index for index, _ in expired} == {first, second} and dead == []
    clock.now = 8.2
    assert sched.expire() == ([], [])       # the later deadline does not count as a second timeout
    assert sched.is_live("A")
    assert_partition(sched)
