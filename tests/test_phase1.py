import numpy as np
import pandas as pd
import pytest

from scripts.phase1 import cutoff, extract, matrix, metrics


def test_cutoff_excludes_unaffordable_ties():
    risk = np.array([0.1, 0.4, 0.4, 0.9])
    assert (risk >= cutoff(risk, 0.5)).sum() == 1
    assert cutoff(risk, 0) > risk.max()
    with pytest.raises(ValueError):
        cutoff([])


def test_history_deduplicates_and_uses_only_prior_arrivals(tmp_path):
    row = {
        "event_id": "a",
        "event_time": "2026-01-01T21:59:50Z",
        "amount": 10,
        "txn_type": "P2P_SEND",
        "channel": "APP",
        "sender.account_id": "alice",
        "sender.balance_before": 100,
        "sender.kyc_tier": 1,
        "sender.account_age_days": 2,
        "sender.device_id": "one",
        "sender.sim_serial_hash": "first",
        "recipient.account_id": "bob",
        "recipient.first_seen_by_sender": True,
        "recipient.is_agent": False,
    }
    second = {
        **row,
        "event_id": "b",
        "event_time": "2026-01-01T22:00:01Z",
        "sender.device_id": "two",
        "amount": 20,
    }
    pd.DataFrame([row, row, second]).to_parquet(tmp_path / "events.parquet")
    pd.DataFrame(
        {"event_id": ["b", "a"], "label": ["FRAUD", "LEGIT"], "scenario": ["example", None]}
    ).to_parquet(tmp_path / "labels.parquet")
    extract(tmp_path, tmp_path / "cache")
    frame = pd.read_parquet(tmp_path / "cache")
    assert frame.fraud.tolist() == [False, True]
    assert frame.previous_amount.tolist() == [0, 10]
    assert frame.device_change.tolist() == [0, 1]
    assert frame.elapsed.tolist() == [86400, 11]
    assert frame.day.nunique() == 2
    assert not {"day", "fraud", "scenario", "event_id", "sender.account_id"}.intersection(
        matrix(frame)
    )
    assert metrics(frame.fraud, frame.amount > 10)["recall"] == 1


def test_coverage_requires_all_days_and_exact_count(tmp_path):
    from scripts.phase1 import validate_cache

    source = {"start": "1970-01-01", "events": 90}
    p = tmp_path / "events.parquet"
    pd.DataFrame({"day": range(90)}).to_parquet(p)
    validate_cache(tmp_path, source)
    with pytest.raises(ValueError):
        validate_cache(tmp_path, {**source, "events": 91})
    pd.DataFrame({"day": [0, *range(89)]}).to_parquet(p)
    with pytest.raises(ValueError):
        validate_cache(tmp_path, source)
