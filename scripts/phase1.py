"""Offline causal transaction classifier and independent population evaluation."""

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from ml.config import load_vocab


def extract(root, dest, profiles=None):
    labels = pq.read_table(
        root / "labels.parquet", columns=["event_id", "label", "scenario"]
    ).to_pandas()
    if not labels.label.isin(["FRAUD", "LEGIT"]).all():
        raise ValueError("unknown label")
    labels = labels.set_index("event_id", verify_integrity=True)
    labels["scenario"] = labels.scenario.fillna("none").astype("category")
    seen = np.zeros(len(labels), dtype=bool)
    vocab = load_vocab()["categories"]
    history = {}
    cols = [
        "event_id",
        "event_time",
        "amount",
        "txn_type",
        "channel",
        "sender.account_id",
        "sender.balance_before",
        "sender.kyc_tier",
        "sender.account_age_days",
        "sender.device_id",
        "sender.sim_serial_hash",
        "recipient.account_id",
        "recipient.first_seen_by_sender",
        "recipient.is_agent",
    ]
    if profiles is not None:
        cols.extend(profiles.extra)
    dest.mkdir(parents=True, exist_ok=False)
    for i, b in enumerate(
        pq.ParquetFile(root / "events.parquet").iter_batches(100000, columns=cols)
    ):
        d = b.to_pandas().drop_duplicates("event_id")
        idx = labels.index.get_indexer(d.event_id)
        if (idx < 0).any():
            raise ValueError("missing labels")
        keep = ~seen[idx]
        seen[idx] = True
        d = d.loc[keep].reset_index(drop=True)
        y = labels.iloc[idx[keep]]
        ts = pd.to_datetime(d.event_time, utc=True).dt.as_unit("s").astype("int64")
        lag = []
        for t, a, dev, sim, r, amt in zip(
            ts,
            d["sender.account_id"],
            d["sender.device_id"],
            d["sender.sim_serial_hash"],
            d["recipient.account_id"],
            d.amount,
            strict=True,
        ):
            last, device, serial, recip, amount, count = history.get(
                a, (t - 86400, dev, sim, None, 0, 0)
            )
            lag.append((max(0, t - last), dev != device, sim != serial, r == recip, amount, count))
            history[a] = (t, dev, sim, r, amt, count + 1)
        x = pd.DataFrame(
            lag,
            columns=[
                "elapsed",
                "device_change",
                "sim_change",
                "repeat_recipient",
                "previous_amount",
                "prior_count",
            ],
        )
        for key in [
            "amount",
            "sender.balance_before",
            "sender.kyc_tier",
            "sender.account_age_days",
            "recipient.first_seen_by_sender",
            "recipient.is_agent",
        ]:
            x[key] = d[key]
        x["drain"] = d.amount / d["sender.balance_before"].clip(lower=1)
        for key in ["channel", "txn_type"]:
            x[key] = d[key].map(vocab[key])
        x["hour"] = (ts // 3600 + 2) % 24
        if profiles is not None:
            profiles.enrich(x, d, ts)
        if x.isna().any().any():
            raise ValueError(x.isna().sum())
        x = x.astype("float32")
        x["day"] = (ts + 7200) // 86400
        x["fraud"] = (y.label == "FRAUD").to_numpy()
        x["scenario"] = y.scenario.to_numpy()
        x.to_parquet(dest / f"{i:04}.parquet", index=False)
        print(root, i, flush=True)
    if not seen.all():
        raise ValueError("unmatched labels")


def cutoff(negative, budget=0.008):
    if len(negative) == 0 or not 0 <= budget < 1:
        raise ValueError("invalid calibration sample or budget")
    k = int(len(negative) * budget)
    return float(np.nextafter(np.sort(np.asarray(negative, dtype=float))[-1 - k], np.inf))


def matrix(x):
    return x.drop(columns=["fraud", "scenario", "day"])


def batches(path):
    for file in sorted(path.glob("*.parquet")):
        yield pd.read_parquet(file)


def validate_cache(path, source):
    first = pd.Timestamp(source["start"]).toordinal() - pd.Timestamp("1970-01-01").toordinal()
    days = set()
    count = 0
    for file in sorted(path.glob("*.parquet")):
        table = pq.read_table(file, columns=["day"])
        days.update(table["day"].unique().to_pylist())
        count += len(table)
    if days != set(range(first, first + 90)) or count != source["events"]:
        raise ValueError("cache coverage differs from dataset manifest")


def train(path, out):
    import lightgbm as lgb

    first = min(next(batches(path)).day)
    rng = np.random.default_rng(42)
    parts = []
    # Keep all fraud and a deterministic sample of legitimate training events.
    # The resulting score is a ranking, not a calibrated fraud probability.
    for x in batches(path):
        parts.append(x[(x.day < first + 60) & (x.fraud | (rng.random(len(x)) < 0.2))])
    fit = pd.concat(parts, ignore_index=True)
    model = lgb.LGBMClassifier(
        n_estimators=100, learning_rate=0.09, num_leaves=31, n_jobs=4, random_state=42, verbosity=-1
    )
    model.fit(matrix(fit), fit.fraud)
    model.booster_.save_model(str(out / "candidate.txt"))
    negatives = []
    for x in batches(path):
        v = x[(x.day >= first + 60) & ~x.fraud]
        if len(v):
            negatives.append(model.predict_proba(matrix(v))[:, 1])
    return cutoff(np.concatenate(negatives))


def metrics(y, alerts):
    y = np.asarray(y, dtype=bool)
    tp = int((alerts & y).sum())
    fp = int((alerts & ~y).sum())
    return dict(
        events=len(y),
        fraud=int(y.sum()),
        tp=tp,
        fp=fp,
        recall=tp / int(y.sum()) if y.any() else None,
        fpr=fp / int((~y).sum()) if (~y).any() else None,
    )


def evaluate(path, out, threshold):
    import lightgbm as lgb
    import yaml

    model = lgb.Booster(model_file=str(out / "candidate.txt"))
    limits = yaml.safe_load(Path("config/features.yaml").read_text())["kyc_daily_limits_rwf"]
    parts = []
    for x in batches(path):
        review = model.predict(matrix(x), num_threads=4) >= threshold
        cap = x["sender.kyc_tier"].map(limits)
        if cap.isna().any():
            raise ValueError("unmapped tier")
        parts.append(
            x[["day", "fraud", "scenario", "sender.kyc_tier"]].assign(
                review=review, tier=x.amount > cap
            )
        )
    rows = pd.concat(parts, ignore_index=True)
    if rows.day.nunique() != 90 or rows.day.max() - rows.day.min() != 89:
        raise ValueError("expected 90 consecutive Kigali days")
    return dict(
        threshold=threshold,
        days=90,
        model=metrics(rows.fraud, rows.review),
        by_tier={int(k): metrics(g.fraud, g.tier) for k, g in rows.groupby("sender.kyc_tier")},
        tier_alone=metrics(rows.fraud, rows.tier),
        model_or_tier=metrics(rows.fraud, rows.review | rows.tier),
        scenarios={k: metrics(g.fraud, g.review) for k, g in rows[rows.fraud].groupby("scenario")},
        periods=[
            metrics(g.fraud, g.review) for _, g in rows.groupby((rows.day - rows.day.min()) // 30)
        ],
    )


def manifests(train_root, eval_root):
    import hashlib
    import json

    info = []
    for root in [train_root, eval_root]:
        raw = (root / "manifest.json").read_bytes()
        m = json.loads(raw)
        cfg = m["config"]
        if cfg["days"] != 90 or cfg["timezone"] != "Africa/Kigali":
            raise ValueError("expected 90 Kigali days")
        info.append(
            dict(
                seed=cfg["seed"],
                events=m["counts"]["events_unique"],
                manifest_sha256=hashlib.sha256(raw).hexdigest(),
                start=cfg["start_date"],
            )
        )
    if info[0]["seed"] == info[1]["seed"]:
        raise ValueError("use independent seeds")
    return info


def main(profile_factory=lambda: None):
    import argparse
    import json

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train", type=Path, default=Path("data/run42"))
    parser.add_argument("--eval", type=Path, default=Path("data/eval"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    sources = manifests(args.train, args.eval)
    args.out.mkdir(parents=True, exist_ok=False)
    extract(args.train, args.out / "fit", profile_factory())
    validate_cache(args.out / "fit", sources[0])
    threshold = train(args.out / "fit", args.out)
    extract(args.eval, args.out / "test", profile_factory())
    validate_cache(args.out / "test", sources[1])
    result = evaluate(args.out / "test", args.out, threshold)
    result["sources"] = sources
    (args.out / "report.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
