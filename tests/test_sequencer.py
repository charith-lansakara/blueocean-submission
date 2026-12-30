import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "services" / "reader"))
from sequencer import Channel


def data(seq):
    return {"type": "DATA", "seq": seq}


def test_in_order_and_duplicate():
    c = Channel(0, 0)
    assert c.accept(data(1), 0) == (True, None)
    assert c.accept(data(1), 0) == (False, None)


def test_gap_asks_once_then_retries_if_resend_is_lost():
    c = Channel(0, 0)
    assert c.accept(data(3), 0) == (False, 1)
    assert c.accept(data(4), 0.1) == (False, None)
    assert c.tick(1.2) == 1


def test_gap_fill_advances():
    c = Channel(4, 0)
    assert c.accept({"type": "GAP_FILL", "seq": 5, "new_seq": 8}, 0)[0]
    assert c.next == 8


def test_quiet_channel_is_probed_for_a_lost_tail():
    c = Channel(9, 0)
    assert c.tick(1) is None
    assert c.tick(6) == 10


def test_reconnect_resumes_after_checkpoint():
    assert Channel(41, 0).accept(data(42), 0) == (True, None)
