"""Causal transfer graph alerts evaluated beside a frozen Phase 2 candidate."""

import argparse
import json
from collections import defaultdict, deque
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from scripts import phase1


class Graph:
    """Retain up to 64 recent inbound transfers per account."""

    def __init__(self):
        self.incoming = defaultdict(lambda: deque(maxlen=64))

    def closes(self, start, target, t, amount):
        # Walk backwards from the sender, enforcing chronological money flow.
        stack = [(start, t, (start,))]
        while stack:
            node, end, path = stack.pop()
            for stamp, source, value, _ in self.incoming.get(node, ()):
                if (
                    not t - 3600 <= stamp <= end
                    or abs(value - amount) > amount * 0.05
                    or source in path
                ):
                    continue
                if source == target:
                    return True
                if len(path) < 3:
                    stack.append((source, stamp, path + (source,)))
        return False

    def observe(self, t, sender, recipient, amount, device, kind):
        if kind == "CASH_OUT":
            recent = [e for e in self.incoming.get(sender, ()) if t - 86400 <= e[0] <= t]
            if len({e[1] for e in recent}) >= 4 and max(e[0] for e in recent) >= t - 1800:
                return "rapid_cashout"
            return ""
        if kind != "P2P_SEND" or sender == recipient:
            return ""
        edges = self.incoming[recipient]
        recent = [e for e in edges if t - 43200 <= e[0] <= t]
        sources = {e[1] for e in recent}
        reason = ""
        if self.closes(sender, recipient, t, amount):
            reason = "cycle"
        elif any(e[3] == device and e[1] != sender for e in recent):
            reason = "shared_device"
        elif sender not in sources and len(sources) >= 4:
            reason = "fan_in"
        edges.append((t, sender, amount, device))
        return reason


def study(root, cache):
    base = json.loads((cache / "conservative.json").read_text())
    import hashlib

    if (
        hashlib.sha256((root / "manifest.json").read_bytes()).hexdigest()
        != base["sources"][1]["manifest_sha256"]
    ):
        raise ValueError("evaluation manifest mismatch")
    phase1.validate_cache(cache / "test", base["sources"][1])
    model = lgb.Booster(model_file=str(cache / "candidate.txt"))
    graph = Graph()
    ids = pq.read_table(root / "labels.parquet", columns=["event_id"]).to_pandas().event_id
    index = pd.Index(ids)
    seen = np.zeros(len(index), dtype=bool)
    columns = [
        "event_id",
        "event_time",
        "sender.account_id",
        "recipient.account_id",
        "amount",
        "sender.device_id",
        "txn_type",
    ]
    parts = []
    events = pq.ParquetFile(root / "events.parquet").iter_batches(100000, columns=columns)
    for i, (b, x) in enumerate(zip(events, phase1.batches(cache / "test"), strict=True)):
        d = b.to_pandas().drop_duplicates("event_id")
        idx = index.get_indexer(d.event_id)
        if (idx < 0).any():
            raise ValueError("unlabelled event")
        d = d.loc[~seen[idx]]
        seen[idx] = True
        ts = pd.to_datetime(d.event_time, utc=True).dt.as_unit("s").astype("int64")
        if not np.array_equal(d.amount.to_numpy(dtype="float32"), x.amount) or not np.array_equal(
            (ts + 7200) // 86400, x.day
        ):
            raise ValueError("misaligned cache")
        reasons = [
            graph.observe(*row) for row in zip(ts, *(d[c] for c in columns[2:]), strict=True)
        ]
        review = model.predict(phase1.matrix(x), num_threads=4) >= base["threshold"]
        parts.append(x[["fraud", "scenario", "day"]].assign(reason=reasons, review=review))
        print(i, flush=True)
    rows = pd.concat(parts, ignore_index=True)
    if not seen.all() or phase1.metrics(rows.fraud, rows.review) != base["model"]:
        raise ValueError("baseline mismatch")

    def compare(g):
        flagged = g.reason != ""
        return dict(
            profile=phase1.metrics(g.fraud, g.review),
            graph=phase1.metrics(g.fraud, flagged),
            combined=phase1.metrics(g.fraud, g.review | flagged),
        )

    return dict(
        sources=base["sources"],
        overall=compare(rows),
        scenarios={k: compare(g) for k, g in rows[rows.fraud].groupby("scenario")},
        periods=[compare(g) for _, g in rows.groupby((rows.day - rows.day.min()) // 30)],
        additional={
            k: dict(fraud=int(g.fraud.sum()), legitimate=int((~g.fraud).sum()))
            for k, g in rows[(~rows.review) & (rows.reason != "")].groupby("reason")
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, required=True)
    parser.add_argument("--eval", type=Path, default=Path("data/eval"))
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    report = study(args.eval, args.cache)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
