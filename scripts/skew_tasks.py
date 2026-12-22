"""reports/skew_tasks.json faylından task müddəti paylanmasını (histoqram) çap edir."""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
d = json.loads((ROOT / "reports" / "skew_tasks.json").read_text(encoding="utf-8"))
durs = d["durations_ms"]
n = len(durs)

print(f"Stage {d['stage_id']} — {d['tasks']} task | {d['config']}")
print(f"Hot zona: {d['hot_zone']} ({d['hot_zone_share_pct']}% pay)")
print("Task müddəti histogramı (ms):")
for lo, hi, label in ((0, 20, "0–20"), (20, 50, "20–50"), (50, 100, "50–100"), (100, 200, "100–200"),
                      (200, 400, "200–400"), (400, 10 ** 9, "400+")):
    c = sum(1 for x in durs if lo <= x < hi)
    bar = "#" * max(1, round(50 * c / n)) if c else ""
    print(f"  {label:>8} ms : {c:>3} task  {bar}")
print(f"min={d['min_ms']} ms | median={d['median_ms']} ms | p90={d['p90_ms']} ms | max={d['max_ms']} ms "
      f"| max/median={d['max_ms'] / d['median_ms']:.1f}x")
print("Ən uzun 5 task (ms):", sorted(durs)[-5:])
