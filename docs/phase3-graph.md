# Phase 3 transfer graph study

Use the [Phase 2 profile study](phase2-profiles.md) to generate the cache
including the conservative report. From the repository root run

```sh
python -m scripts.phase3 --cache /tmp/fade-profile-study --out /tmp/graph.json
```

The detector reads synthetic events in arrival order, skipping repeated IDs.
The model and cutoff stay frozen. The comparison checks manifest identity,
calendar coverage, batch alignment by amount and day, and reproduction of
Phase 2 model counts. Rebuild the cache if inputs or row order change.

## What triggers review

The graph stores the last 64 incoming person-to-person transfers per
recipient. It checks prior arrivals before inserting the current edge.
The first matching reason gets credit for each additional alert.

- A cycle closes a path of two to four transfers within an hour. Times must
  be nondecreasing along the path and amounts within 5% of the closing amount.
- Two different senders use the same device to pay the same recipient within
  12 hours.
- A new sender brings the number of distinct senders to at least five
  within 12 hours.
- A withdrawal follows receipts from at least four distinct senders in
  24 hours, with at least one receipt in the last 30 minutes.

The combined result counts an alert from either the graph or the profile.
It excludes production rules and tier holds. The graph cannot retroactively
flag earlier members of a newly discovered chain. Busy recipients may lose
older edges to the history cap. The number of accounts in memory can grow
throughout the replay. This offline experiment does not persist graph state
or modify live decisions.

## Results

The [90-day comparison](../bench/results/phase3/report.json) includes
5,627,374 synthetic transactions with 22,082 fraud labels.

| Metric | Profile alone | Profile plus graph |
|---|---:|---:|
| Mule events caught | 60/110 | 103/110 |
| Circular events caught | 1,062/1,125 | 1,113/1,125 |
| Overall recall | 97.62% | 98.04% |
| False positive rate | 0.662% | 0.696% |
| Legitimate events flagged | 37,100 | 39,013 |

The first 30 days exceeded the target at 1.036% false positives.
Cycles and shared devices together added 54 fraud alerts and one false
alert. Fan-in and rapid cash-out added 40 fraud alerts and 1,912 false
alerts. Those two signals need corroboration before automated intervention.
The same synthetic population was used for prior studies, and the detector
design drew on simulator scenarios. Validate against independent activity
before rollout.
