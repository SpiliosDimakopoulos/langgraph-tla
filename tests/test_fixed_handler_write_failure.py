"""Mirror of the handler candidate: re-raising the marker write's failure
(as the async loop does) keeps the handler from running."""
import pytest

from faults import FailWritesSaver, WriteFailed, failing_with_handler
from graphs import assert_pinned
from patches import raise_handler_write_failures


def test_fixed_handler_write_failure():
    assert_pinned()
    calls = {"a": 0, "h": 0}
    saver = FailWritesSaver("__error_source_node__")
    with raise_handler_write_failures():
        graph = failing_with_handler(calls, saver)
        with pytest.raises(WriteFailed):
            graph.invoke({"log": []}, {"configurable": {"thread_id": "t"}}, durability="sync")
    assert calls["h"] == 0
