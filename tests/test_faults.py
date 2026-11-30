"""Unit tests for FaultInjector."""

import random

import pytest

from lanfiledrop.faults import FaultInjector


def test_default_injector_is_inert():
    faults = FaultInjector()
    data = bytes(100)
    assert faults.maybe_corrupt(data) is data
    for _ in range(1000):
        faults.chunk_served()  # must not exit


def test_corruption_flips_exactly_one_byte_and_keeps_length():
    faults = FaultInjector(corrupt_rate=1.0, rng=random.Random(1))
    data = bytes(range(256))
    damaged = faults.maybe_corrupt(data)
    assert len(damaged) == len(data)
    assert sum(a != b for a, b in zip(data, damaged)) == 1
    assert faults.corrupted == 1


def test_corrupt_rate_is_respected_statistically():
    faults = FaultInjector(corrupt_rate=0.2, rng=random.Random(42))
    for _ in range(2000):
        faults.maybe_corrupt(b"x" * 16)
    assert 300 < faults.corrupted < 500


def test_dies_after_exactly_n_chunks():
    died = []
    faults = FaultInjector(die_after=3, die=lambda: died.append(True))
    faults.chunk_served()
    faults.chunk_served()
    assert died == []
    faults.chunk_served()
    assert died == [True]


@pytest.mark.parametrize("kwargs", [{"corrupt_rate": -0.1}, {"corrupt_rate": 1.5}, {"die_after": -1}])
def test_invalid_arguments(kwargs):
    with pytest.raises(ValueError):
        FaultInjector(**kwargs)
