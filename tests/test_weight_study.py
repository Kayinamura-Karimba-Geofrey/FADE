import pandas as pd
import pytest

from scripts.weight_study import study


def test_threshold_frozen_before_holdout():
    rows = pd.DataFrame(
        dict(
            config_label=["combined"] * 4,
            event_id=list("abcd"),
            event_time_ms=[1, 1, 2, 2],
            label=["FRAUD", "LEGIT"] * 2,
            rule_score=[0, 100, 0, 100],
            ml_score=[80, 10, 80, 20],
        )
    )
    result = study(rows, 2)
    assert result["holdout"]["fpr"] == 1
    assert result["holdout"]["threshold"] == 11
    assert result["holdout"]["rule_percent"] == 0
    rows.loc[0, "ml_score"] = -1
    with pytest.raises(ValueError):
        study(rows, 2)
