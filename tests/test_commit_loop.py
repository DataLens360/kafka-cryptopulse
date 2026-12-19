import pytest

from cryptopulse.commit_loop import process_then_commit


class Msg:
    def __init__(self, offset):
        self._o = offset

    def error(self):
        return None

    def offset(self):
        return self._o


class FakeConsumer:
    def __init__(self, offsets):
        self.msgs = [Msg(o) for o in offsets]
        self.events = []

    def poll(self, t):
        return self.msgs.pop(0) if self.msgs else None

    def commit(self, message, asynchronous):
        assert asynchronous is False
        self.events.append(("commit", message.offset()))


def test_commit_happens_after_handler_for_every_message():
    c = FakeConsumer([0, 1, 2])
    n = process_then_commit(c, lambda m: c.events.append(("handle", m.offset())), stop_after=3)
    assert n == 3
    assert c.events == [("handle", 0), ("commit", 0), ("handle", 1), ("commit", 1),
                        ("handle", 2), ("commit", 2)]


def test_handler_failure_means_no_commit_for_that_message():
    c = FakeConsumer([0, 1, 2])

    def handler(m):
        if m.offset() == 1:
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError):
        process_then_commit(c, handler)
    assert c.events == [("commit", 0)]        # message 1 was NOT committed, message 2 never read


def test_stop_after_limits_messages():
    c = FakeConsumer([0, 1, 2, 3])
    assert process_then_commit(c, lambda m: None, stop_after=2) == 2
    assert [e for e in c.events] == [("commit", 0), ("commit", 1)]


def test_idle_timeout_stops_the_loop():
    c = FakeConsumer([])
    assert process_then_commit(c, lambda m: None, idle_timeout=0.0) == 0
