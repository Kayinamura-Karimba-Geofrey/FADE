import pandas as pd

from scripts.phase2 import Profile, Profiles


def test_profile_before_current_event_and_cold_start():
    p = Profile()
    for i in range(5):
        v = p.observe(100 + 10 * i, 100, "r", "d", "APP", 1, 2)
        assert v[:2] == (1, 1)
    assert p.observe(160, 500, "new", "d", "APP", 4, 6) == (5, 2, 6 / 13, 0, 1, 1, 25)


def test_familiarity_wraps_midnight_and_evicts_old_locations():
    p = Profile()
    p.observe(21 * 3600, 1, "old", "d", "APP", 1, 1)
    assert p.observe(22 * 3600, 1, "new", "d", "APP", 0, 0)[2] == 2 / 9
    for i in range(15):
        p.observe(22 * 3600 + i, 1, "new", "d", "APP", 0, 0)
    v = p.observe(23 * 3600, 1, "old", "d", "APP", 1, 1)
    assert v[3] == 0 and v[-1] == 2
    assert len(p.recent) == 16


def test_sender_isolation_and_cross_batch_history():
    profiles = Profiles()

    def score(sender):
        d = pd.DataFrame(
            {
                "sender.account_id": [sender],
                "recipient.account_id": ["r"],
                "sender.device_id": ["d"],
                "channel": ["APP"],
                "sender.geo.lat": [0],
                "sender.geo.lon": [0],
                "amount": [50],
            }
        )
        x = pd.DataFrame(index=d.index)
        profiles.enrich(x, d, [100])
        assert list(x.columns) == Profiles.columns
        return x.device_share.iloc[0]

    assert [score(s) for s in ["a", "b", "a"]] == [0, 0, 1]
