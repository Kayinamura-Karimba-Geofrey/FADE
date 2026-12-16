"""Offline raw-score study. Production rule floors and overrides are excluded.

python -m scripts.weight_study decisions.parquet --split 2026-03-10T00:00:00Z
Use earlier UTC events for selection and later events for a single holdout check.
"""

import argparse
import json

import pyarrow.parquet as pq

from scripts.detection_report import recall_at_fpr, utc_milliseconds


def study(rows, split):
    rows = rows[rows.config_label == "combined"]
    if rows.event_id.duplicated().any() or rows.isna().any().any():
        raise ValueError("missing values or duplicate combined events")
    if not rows.label.isin(["LEGIT", "FRAUD"]).all() or not all(
        rows[c].between(0, 100).all() for c in ["rule_score", "ml_score"]
    ):
        raise ValueError("requires labels and complete 0-100 scores")
    train = rows[rows.event_time_ms < split]
    test = rows[rows.event_time_ms >= split]
    if any(part.label.nunique() != 2 for part in [train, test]):
        raise ValueError("both periods must contain fraud and legitimate events")

    def scores(part, weight):
        return (weight * part.rule_score + (100 - weight) * part.ml_score + 50) // 100

    trials = []
    for weight in (55, 0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100):
        risk = scores(train, weight)
        metric = recall_at_fpr(
            risk[train.label == "LEGIT"].tolist(), risk[train.label == "FRAUD"].tolist()
        )
        trials.append(dict(rule_percent=weight, **metric))
    best = max(trials, key=lambda t: (t["point"], -t["fpr"]))

    def evaluate(candidate):
        flagged = scores(test, candidate["rule_percent"]) >= candidate["threshold"]
        return dict(
            rule_percent=candidate["rule_percent"],
            threshold=candidate["threshold"],
            recall=float(flagged[test.label == "FRAUD"].mean()),
            fpr=float(flagged[test.label == "LEGIT"].mean()),
        )

    return dict(
        calibration=trials,
        holdout=evaluate(best),
        default_weights_holdout=evaluate(trials[0]),
        split_ms=split,
        holdout_events=len(test),
        calibration_events=len(train),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("decisions")
    parser.add_argument("--split", type=utc_milliseconds, required=True)
    args = parser.parse_args()
    columns = ["config_label", "event_id", "event_time_ms", "rule_score", "ml_score", "label"]
    print(
        json.dumps(
            study(pq.read_table(args.decisions, columns=columns).to_pandas(), args.split), indent=2
        )
    )
