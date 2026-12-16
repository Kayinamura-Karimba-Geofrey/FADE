import pytest

from scripts.phase3 import Graph


def send(graph, t, a, b, amount=100, device=None):
    return graph.observe(t, a, b, amount, device or a, "P2P_SEND")


@pytest.mark.parametrize("path", ["ab", "abc", "abcd"])
def test_cycle_length_and_amount(path):
    g = Graph()
    for t, (a, b) in enumerate(zip(path[:-1], path[1:], strict=True)):
        assert not send(g, t, a, b)
    assert not send(g, 5, path[-1], path[0], 106)
    assert send(g, 6, path[-1], path[0]) == "cycle"
    assert not send(g, 3604, path[-1], path[0])


def test_reject_out_of_order_money_flow():
    g = Graph()
    send(g, 10, "a", "b")
    send(g, 5, "b", "c")
    assert not send(g, 20, "c", "a")
    assert not send(g, 1, "b", "a")


def test_device_and_distinct_sources():
    g = Graph()
    for i in range(6):
        assert not send(g, i, "a", "target")
    assert send(g, 7, "b", "target", device="a") == "shared_device"
    for sender in "cd":
        assert not send(g, 8, sender, "target")
    assert send(g, 9, "e", "target") == "fan_in"
    assert not send(g, 45000, "f", "target")


def test_cashout_requires_recent_inbound_and_four_senders():
    g = Graph()

    def withdraw(t):
        return g.observe(t, "wallet", "agent", 100, "dev", "CASH_OUT")

    for sender in "abc":
        send(g, 0, sender, "wallet")
    assert not withdraw(60)
    send(g, 100, "d", "wallet")
    assert withdraw(1900) == "rapid_cashout"
    assert not withdraw(1901)
    assert "agent" not in g.incoming


def test_memory_bound_and_self_transfer():
    g = Graph()
    assert not send(g, 1, "a", "a")
    for t in range(70):
        send(g, t, "a", "b")
    assert len(g.incoming["b"]) == 64
    assert g.incoming["b"][0][0] == 6
