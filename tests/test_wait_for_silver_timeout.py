"""Fast, deterministic test for a real bug found in a correctness audit:
tests/test_cdc_chaos.py's `_wait_for_silver_to_reflect` used to `return` its last
observed (possibly stale) snapshot on timeout instead of raising. A caller that
only checked "is my order_id present" -- not every caller re-verifies source_lsn
itself -- could get a spurious *pass* from a leftover stale row with zero indication
a timeout ever happened. This monkeypatches `_silver_rows` (the module's only I/O
boundary) to simulate both a real timeout and a real success, without touching
Docker -- `test_cdc_chaos.py` itself is `pytest.mark.chaos` and needs the live
stack, but the helper's control-flow logic doesn't, so it's tested here instead.
"""
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import test_cdc_chaos as chaos  # noqa: E402


def test_timeout_raises_instead_of_returning_stale_rows(monkeypatch):
    stale_row = {"source_lsn": 100}  # <= after_lsn: this order_id never got fresh

    def fake_silver_rows():
        return {42: stale_row}

    monkeypatch.setattr(chaos, "_silver_rows", fake_silver_rows)
    monkeypatch.setattr(time, "sleep", lambda _: None)  # don't actually wait in a unit test

    with pytest.raises(TimeoutError, match="42"):
        chaos._wait_for_silver_to_reflect({42}, after_lsn=100, timeout=1, poll_interval=1)


def test_missing_order_id_also_raises(monkeypatch):
    monkeypatch.setattr(chaos, "_silver_rows", lambda: {})
    monkeypatch.setattr(time, "sleep", lambda _: None)

    with pytest.raises(TimeoutError, match="missing entirely"):
        chaos._wait_for_silver_to_reflect({99}, after_lsn=0, timeout=1, poll_interval=1)


def test_real_fresh_row_returns_normally_not_a_false_pass_but_a_real_one(monkeypatch):
    fresh_row = {"source_lsn": 500}
    monkeypatch.setattr(chaos, "_silver_rows", lambda: {42: fresh_row})
    monkeypatch.setattr(time, "sleep", lambda _: None)

    result = chaos._wait_for_silver_to_reflect({42}, after_lsn=100, timeout=1, poll_interval=1)
    assert result == {42: fresh_row}
