#!/usr/bin/env python3
"""Turn a replay ``decisions.parquet`` into detection-quality evidence.

The replay command writes one row per (event, config).  This script computes
the operating-point confusion matrices, Wilson confidence intervals, recall at
a 1% false-positive budget, per-scenario recall and segment fairness from those
rows.  Results are written as ``detection.json`` and ``detection.md`` so the
README tables and the release report can quote committed evidence.

Usage:
  python3 scripts/detection_report.py \
      --decisions /tmp/replay-eval-ignore/decisions.parquet \
      --dataset data/eval --out bench/results/2026-11-19/detection.json

A replay window that ends early (crash, timeout) is analysed as-is; the output
records the observed event count and window so the number is never mistaken for
a full-dataset result.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import shlex
import sys
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq


def wilson(k: int, n: int, z: float = 1.96) -> list[float]:
    if n == 0:
        return [0.0, 0.0]
    p = k / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    margin = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return [max(0.0, centre - margin), min(1.0, centre + margin)]


def point(n: int, d: int) -> dict:
    value = (n / d) if d else 0.0
    return {"point": value, "n": n, "d": d, "ci95": wilson(n, d)}


def recall_at_fpr(legit_risk, fraud_risk, budget: float = 0.01) -> dict:
    """Highest recall whose empirical FPR is <= budget, using risk as score."""
    if not fraud_risk or not legit_risk:
        return {
            "point": 0.0,
            "ci95": [0.0, 0.0],
            "threshold": None,
            "fpr": None,
            "n": 0,
            "d": len(fraud_risk),
        }
    ordered = sorted(legit_risk)
    # Allow at most floor(budget * |legit|) false positives.
    allowed = int(len(ordered) * budget)
    # Risk scores are integers and alerts include ties. Exclude the first
    # unaffordable score and all examples tied at that score.
    threshold = (
        ordered[-allowed - 1] + 1 if allowed < len(ordered) else min(ordered[0], min(fraud_risk))
    )
    hits = sum(1 for r in fraud_risk if r >= threshold)
    flagged = sum(1 for r in legit_risk if r >= threshold)
    return {
        "point": hits / len(fraud_risk),
        "ci95": wilson(hits, len(fraud_risk)),
        "threshold": threshold,
        "fpr": flagged / len(ordered) if ordered else 0.0,
        "n": hits,
        "d": len(fraud_risk),
    }


def mcnemar(baseline_alert: dict, combined_alert: dict) -> dict:
    b01 = sum(1 for e in baseline_alert if not baseline_alert[e] and combined_alert.get(e))
    b10 = sum(1 for e in baseline_alert if baseline_alert[e] and not combined_alert.get(e))
    # Exact binomial two-sided p-value.
    n = b01 + b10
    if n == 0:
        p = 1.0
    else:
        k = min(b01, b10)
        p = min(1.0, 2 * sum(math.comb(n, i) for i in range(k + 1)) / (2**n))
    return {"baseline_only": b10, "combined_only": b01, "p_value": p}


def utc_milliseconds(value: str) -> int:
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            raise ValueError
    except ValueError as exc:
        raise argparse.ArgumentTypeError("expected an ISO 8601 timestamp with a timezone") from exc
    return int(stamp.timestamp() * 1000)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--decisions", required=True)
    ap.add_argument(
        "--source",
        choices=["synthetic", "external", "shadow", "unspecified"],
        default="unspecified",
    )
    ap.add_argument("--min-days", type=int, default=1)
    ap.add_argument("--dataset", default="data/eval")
    ap.add_argument("--out", required=True)
    ap.add_argument("--fpr-budget", type=float, default=0.01)
    ap.add_argument(
        "--from", dest="start", type=utc_milliseconds, help="inclusive score window start"
    )
    ap.add_argument("--to", dest="end", type=utc_milliseconds, help="exclusive score window end")
    args = ap.parse_args()
    if not 0 <= args.fpr_budget <= 1:
        ap.error("--fpr-budget must be between 0 and 1")

    if args.start is not None and args.end is not None and args.start >= args.end:
        ap.error("--from must be earlier than --to")
    filters = []
    if args.start is not None:
        filters.append(("event_time_ms", ">=", args.start))
    if args.end is not None:
        filters.append(("event_time_ms", "<", args.end))
    table = pq.read_table(args.decisions, filters=filters or None).to_pandas()
    if table.empty:
        ap.error("no scored events in the requested window")
    required = {
        "config_label",
        "event_id",
        "label",
        "scenario",
        "segment",
        "decision",
        "risk",
        "event_time_ms",
    }
    missing = required - set(table.columns)
    if missing:
        raise SystemExit(f"decisions file missing columns: {sorted(missing)}")

    if table[list(required - {"scenario", "segment"})].isna().any().any():
        ap.error("missing required decision values")
    if (
        not table.label.isin(["FRAUD", "LEGIT"]).all()
        or not table.decision.isin(["ALLOW", "STEP_UP", "HOLD", "BLOCK"]).all()
        or not table.risk.between(0, 100).all()
    ):
        ap.error("invalid label, action or risk")
    if table.duplicated(["config_label", "event_id"]).any():
        ap.error("duplicate event within configuration")
    reference = None
    for _, group in table.groupby("config_label"):
        inputs = group.set_index("event_id")[
            ["label", "event_time_ms", "scenario", "segment"]
        ].sort_index()
        if reference is not None and not inputs.equals(reference):
            ap.error("configurations must score identical labelled events")
        reference = inputs

    configs: dict[str, dict] = {}
    alerts_by_config: dict[str, dict[str, bool]] = {}
    for name in sorted(table.config_label.unique()):
        rows = table[table.config_label == name]
        fraud = rows[rows.label == "FRAUD"]
        legit = rows[rows.label == "LEGIT"]
        alert = rows.decision != "ALLOW"
        tp = int((alert & (rows.label == "FRAUD")).sum())
        fp = int((alert & (rows.label == "LEGIT")).sum())
        fn = len(fraud) - tp
        tn = len(legit) - fp
        alerts_by_config[name] = dict(zip(fraud.event_id, alert.loc[fraud.index], strict=True))
        configs[name] = {
            "events": len(rows),
            "fraud_events": len(fraud),
            "legit_events": len(legit),
            "alerts": int(alert.sum()),
            "tp": tp,
            "fp": fp,
            "legitimate_by_action": {
                action: int((legit.decision == action).sum())
                for action in ("ALLOW", "STEP_UP", "HOLD", "BLOCK")
            },
            "fn": fn,
            "tn": tn,
            "recall": point(tp, len(fraud)),
            "fpr": point(fp, len(legit)),
            "precision": point(tp, tp + fp),
            "recall_at_fpr": recall_at_fpr(
                legit.risk.tolist(), fraud.risk.tolist(), args.fpr_budget
            ),
            "per_scenario": {},
            "scenario_misses": {},
            "per_day": {},
        }
        for scenario, group in fraud.groupby("scenario"):
            caught = int((group.decision != "ALLOW").sum())
            configs[name]["per_scenario"][scenario] = point(caught, len(group))
            cutoff = configs[name]["recall_at_fpr"]["threshold"]
            configs[name]["scenario_misses"][scenario] = {
                "allowed": len(group) - caught,
                "below_budget_threshold": int((group.risk < cutoff).sum())
                if cutoff is not None
                else None,
            }
        for day, group in rows.groupby(rows.event_time_ms // 86_400_000):
            f = group[group.label == "FRAUD"]
            configs[name]["per_day"][str(int(day))] = point(
                int((f.decision != "ALLOW").sum()), len(f)
            )

    # Segment fairness: FPR in the worst segment divided by overall FPR.
    fairness = {}
    combined_rows = table[table.config_label == "combined"]
    legit = combined_rows[combined_rows.label == "LEGIT"]
    overall_fpr = (legit.decision != "ALLOW").mean() if len(legit) else 0.0
    for segment, group in legit.groupby("segment"):
        fpr = (group.decision != "ALLOW").mean()
        fairness[segment] = {
            "fpr": fpr,
            "ci95": wilson(int((group.decision != "ALLOW").sum()), len(group)),
            "above_double_overall": bool(fpr > 2 * overall_fpr),
            "n": len(group),
            "ratio_to_overall": (fpr / overall_fpr) if overall_fpr else None,
        }

    base = configs.get("baseline", {})
    comb = configs.get("combined", {})
    lift = {
        "recall_points": 100
        * (comb.get("recall", {}).get("point", 0) - base.get("recall", {}).get("point", 0))
    }
    if "baseline" in alerts_by_config and "combined" in alerts_by_config:
        mcn = mcnemar(alerts_by_config["baseline"], alerts_by_config["combined"])
    else:
        mcn = {}

    span_start = int(table.event_time_ms.min())
    span_end = int(table.event_time_ms.max())
    days = table.event_time_ms // 86_400_000
    if (
        args.min_days < 1
        or days.nunique() < args.min_days
        or (args.min_days > 1 and days.nunique() != days.max() - days.min() + 1)
    ):
        ap.error("insufficient contiguous UTC days with scored events")
    manifest = Path(args.dataset) / "manifest.json"
    with Path(args.decisions).open("rb") as decisions_file:
        decisions_hash = hashlib.file_digest(decisions_file, "sha256").hexdigest()
    payload = {
        "generated_at": datetime.now(UTC).isoformat(),
        "dataset": {
            "name": str(Path(args.dataset)),
            "source_declared": args.source,
            "utc_days_with_events": int(days.nunique()),
            "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()
            if manifest.exists()
            else None,
            "events_in_window": int(len(table) // max(1, table.config_label.nunique())),
            "fraud_events_in_window": len(
                table[(table.config_label == "combined") & (table.label == "FRAUD")]
            ),
            "window_start_ms": span_start,
            "window_end_ms": span_end,
            "window_days": round((span_end - span_start) / 86_400_000, 3),
            "note": "Coverage reflects scored events in the supplied replay artifact.",
        },
        "operating_point": "decision != ALLOW (STEP_UP, HOLD or BLOCK)",
        "decisions_sha256": decisions_hash,
        "command": shlex.join(["python3", *sys.argv]),
        "configs": configs,
        "lift_over_rules_only": lift,
        "fairness": {
            "max_fpr_ratio": max(
                (v["ratio_to_overall"] or 0.0 for v in fairness.values()), default=0.0
            ),
            "segments": fairness,
        },
        "robustness": {
            "cold_start": {
                "recall": None,
                "note": "Segment labels in the evaluation manifest do not identify account age; not measured in this window.",
            }
        },
        "mcnemar_baseline_vs_combined": mcn,
        "fpr_budget": args.fpr_budget,
    }
    if "account_age_days" in combined_rows:
        young = combined_rows[combined_rows.account_age_days.between(0, 6)]
        positives = young[young.label == "FRAUD"]
        negatives = young[young.label == "LEGIT"]
        payload["robustness"]["cold_start"] = {
            "events": len(young),
            "recall": point(int((positives.decision != "ALLOW").sum()), len(positives))
            if len(positives)
            else None,
            "fpr": point(int((negatives.decision != "ALLOW").sum()), len(negatives))
            if len(negatives)
            else None,
            "note": "Sender account age under seven days at event time.",
        }
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2) + "\n")

    md = [
        "# Detection quality",
        "",
        f"Generated {payload['generated_at']} from `{args.decisions}`.",
        "",
        f"Window: {payload['dataset']['window_days']:.2f} days, "
        f"{payload['dataset']['events_in_window']:,} events, "
        f"{payload['dataset']['fraud_events_in_window']} fraud events.",
        "",
        f"| config | events | recall | 95% CI | FPR | precision | recall @ ≤{args.fpr_budget:.1%} FPR |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for name, c in configs.items():
        bounded = c["recall_at_fpr"]
        constrained_recall = (
            f"{bounded['point']:.1%}" if bounded["threshold"] is not None else "n/a"
        )
        md.append(
            f"| {name} | {c['events']:,} | {c['recall']['point']:.1%} | "
            f"{c['recall']['ci95'][0]:.1%}–{c['recall']['ci95'][1]:.1%} | "
            f"{c['fpr']['point']:.2%} | {c['precision']['point']:.1%} | "
            f"{constrained_recall} |"
        )
    md += ["", "## Per-scenario recall", ""]
    scenarios = sorted({s for c in configs.values() for s in c["per_scenario"]})
    md.append("| scenario | fraud events | " + " | ".join(configs) + " |")
    md.append("| --- | --- | " + " | ".join("---" for _ in configs) + " |")
    for scenario in scenarios:
        counts = [configs[n]["per_scenario"].get(scenario, {}).get("d", 0) for n in configs]
        cells = []
        for n in configs:
            p = configs[n]["per_scenario"].get(scenario)
            cells.append(
                f"{p['point']:.1%} ({p['n']}/{p['d']}, CI {p['ci95'][0]:.1%}–{p['ci95'][1]:.1%})"
                if p
                else "n/a"
            )
        md.append(f"| {scenario} | {max(counts)} | " + " | ".join(cells) + " |")
    md += [
        "",
        f"Recall lift over rules-only: **{lift['recall_points']:+.1f} points**.",
        f"McNemar baseline vs combined: {mcn.get('combined_only', 0)} newly caught, "
        f"{mcn.get('baseline_only', 0)} lost, p={mcn.get('p_value', 1):.3g}.",
        "",
        f"Worst-segment FPR ratio: **{payload['fairness']['max_fpr_ratio']:.2f}×**.",
        "",
        "_Metrics cover the events scored in the supplied replay artifact._",
    ]
    Path(out.with_suffix(".md")).write_text("\n".join(md) + "\n")
    print("\n".join(md))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
