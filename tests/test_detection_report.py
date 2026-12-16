import json
import sys

import pyarrow as pa
import pyarrow.parquet as pq

from scripts.detection_report import main, recall_at_fpr


def test_recall_at_fpr_excludes_ties_at_unaffordable_cutoff():
    result = recall_at_fpr([10, 20, 20, 30], [10, 20, 21, 45], budget=0.5)
    assert result["threshold"] == 21
    assert result["fpr"] == 0.25
    assert result["point"] == 0.5


def test_recall_at_fpr_preserves_fraud_above_highest_legitimate_score():
    result = recall_at_fpr([25, 40], [20, 45], budget=0)
    assert result["threshold"] == 41
    assert result["fpr"] == 0
    assert result["point"] == 0.5


def test_recall_at_fpr_requires_both_classes():
    result = recall_at_fpr([], [20, 45])
    assert result["threshold"] is None
    assert result["fpr"] is None


def test_paired_detection_comparison_counts_only_fraud(tmp_path, monkeypatch):
    decisions = tmp_path / "decisions.parquet"
    report = tmp_path / "detection.json"
    pq.write_table(
        pa.table(
            {
                "config_label": ["baseline", "baseline", "combined", "combined"],
                "event_id": ["fraud", "legit", "fraud", "legit"],
                "label": ["FRAUD", "LEGIT"] * 2,
                "scenario": ["VELOCITY", ""] * 2,
                "segment": ["urban"] * 4,
                "decision": ["ALLOW", "ALLOW", "HOLD", "HOLD"],
                "risk": [0, 0, 80, 80],
                "account_age_days": [6, 7] * 2,
                "event_time_ms": [1000, 2000] * 2,
            }
        ),
        decisions,
    )
    monkeypatch.setattr(
        sys, "argv", ["detection_report.py", "--decisions", str(decisions), "--out", str(report)]
    )

    assert main() == 0
    result = json.loads(report.read_text())
    cold = result["robustness"]["cold_start"]
    assert cold["events"] == 1 and cold["recall"]["point"] == 1 and cold["fpr"] is None
    assert result["fairness"]["segments"]["urban"]["above_double_overall"] is False
    assert result["mcnemar_baseline_vs_combined"]["combined_only"] == 1
    assert result["configs"]["combined"]["fp"] == 1
    assert result["configs"]["combined"]["scenario_misses"]["VELOCITY"] == {
        "allowed": 0,
        "below_budget_threshold": 1,
    }
    assert result["configs"]["combined"]["legitimate_by_action"] == {
        "ALLOW": 0,
        "STEP_UP": 0,
        "HOLD": 1,
        "BLOCK": 0,
    }
    import pytest

    assert result["dataset"]["source_declared"] == "unspecified"
    monkeypatch.setattr(sys, "argv", sys.argv + ["--min-days", "90"])
    with pytest.raises(SystemExit):
        main()
    monkeypatch.setattr(sys, "argv", sys.argv[:-2])
    pq.write_table(pq.read_table(decisions).slice(0, 3), decisions)
    with pytest.raises(SystemExit):
        main()
