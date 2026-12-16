"""Evaluate per-sender profiles with the Phase 1 train and evaluation protocol."""

from collections import deque
from dataclasses import dataclass, field

from scripts import phase1


@dataclass(slots=True)
class Profile:
    # Bounded arrival history. Scores always use the state before this event.
    recent: deque = field(default_factory=lambda: deque(maxlen=16))
    hours: list = field(default_factory=lambda: [0] * 24)
    total: int = 0
    count: int = 0
    last: int = 0
    interval: float = 0.0

    def observe(self, t, amount, recipient, device, channel, lat, lon):
        hour = (t // 3600 + 2) % 24
        n = self.count
        gap = max(0, t - self.last)
        recent = self.recent
        size = len(recent)
        familiar_hour = sum(self.hours[(hour + i) % 24] for i in (-1, 0, 1))
        result = (
            amount * n / max(1, self.total) if n >= 5 else 1,
            gap / max(1, self.interval) if n >= 5 else 1,
            (familiar_hour + 1) / (n + 8),
            sum(r[0] == recipient for r in recent) / max(1, size),
            sum(r[1] == device for r in recent) / max(1, size),
            sum(r[2] == channel for r in recent) / max(1, size),
            min(((lat - r[3]) ** 2 + (lon - r[4]) ** 2 for r in recent), default=0),
        )
        if n:
            self.interval += (gap - self.interval) / n
        self.last = max(self.last, t)
        self.total += amount
        self.count += 1
        self.hours[hour] += 1
        recent.append((recipient, device, channel, lat, lon))
        return result


class Profiles:
    columns = [
        "relative_amount",
        "relative_gap",
        "hour_familiarity",
        "recipient_share",
        "device_share",
        "channel_share",
        "nearest_geo_deg_squared",
    ]
    extra = ["sender.geo.lat", "sender.geo.lon"]

    def __init__(self):
        self.senders = {}

    def enrich(self, x, d, ts):
        import pandas as pd

        values = []
        for a, t, amt, r, dev, ch, lat, lon in zip(
            d["sender.account_id"],
            ts,
            d.amount,
            d["recipient.account_id"],
            d["sender.device_id"],
            d.channel,
            d["sender.geo.lat"],
            d["sender.geo.lon"],
            strict=True,
        ):
            if a not in self.senders:
                self.senders[a] = Profile()
            values.append(self.senders[a].observe(t, amt, r, dev, ch, lat, lon))
        x[self.columns] = pd.DataFrame(values, columns=self.columns, index=x.index)


def conservative_report(out):
    """Recalibrate the saved profile model using only the final 30 training days."""
    import json

    import lightgbm as lgb
    import numpy as np

    initial = json.loads((out / "report.json").read_text())
    sources = initial["sources"]
    for name, source in zip(["fit", "test"], sources, strict=True):
        phase1.validate_cache(out / name, source)
    model = lgb.Booster(model_file=str(out / "candidate.txt"))
    first = min(next(phase1.batches(out / "fit")).day)
    negatives = []
    for batch in phase1.batches(out / "fit"):
        rows = batch[(batch.day >= first + 60) & ~batch.fraud]
        if len(rows):
            negatives.append(model.predict(phase1.matrix(rows), num_threads=4))
    threshold = phase1.cutoff(np.concatenate(negatives), budget=0.005)
    report = phase1.evaluate(out / "test", out, threshold)
    report["sources"] = sources
    (out / "conservative.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    phase1.main(Profiles)
