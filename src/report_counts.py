"""
report_counts.py — row counts of every gold / ops table, to prove idempotency on any path.

    python -m src.report_counts                 # print the counts
    python -m src.report_counts --save before   # also save them to docs/deploy_evidence/counts_before.json
    (run the job again)
    python -m src.report_counts --compare before   # -> table before / now / identical

ops.dq_results and ops.drift_report are audit logs: they grow when SILVER is re-run (one entry per file per run).
The marts (gold.*) and ops.schema_registry must not change.
"""
from __future__ import annotations

import argparse
import json

from sqlalchemy import text

from . import config
from .storage import gold_engine, qualify

TABLES = ["gold.daily_rides", "gold.hourly_profile", "gold.station_day", "gold.weather_daily", "gold.weather_hourly",
          "ops.schema_registry", "ops.dq_results", "ops.drift_report"]
EVIDENCE = config.ROOT / "docs" / "deploy_evidence"


def counts() -> dict:
    out = {}
    eng = gold_engine()
    queries = {t: f"SELECT COUNT(*) FROM {qualify(t)}" for t in TABLES}
    queries["SUM(gold.daily_rides.rides)"] = f"SELECT COALESCE(SUM(rides),0) FROM {qualify('gold.daily_rides')}"
    for k, q in queries.items():
        try:                                   # one connection per table: a missing table must not abort the others
            with eng.connect() as c:
                out[k] = int(c.execute(text(q)).scalar())
        except Exception:
            out[k] = None                      # table not created yet (e.g. drift never ran)
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--save", metavar="NAME"); ap.add_argument("--compare", metavar="NAME")
    a = ap.parse_args(argv)
    now = counts()
    if a.save:
        EVIDENCE.mkdir(parents=True, exist_ok=True)
        (EVIDENCE / f"counts_{a.save}.json").write_text(json.dumps(now, indent=2), encoding="utf-8")
        print(f"saved docs/deploy_evidence/counts_{a.save}.json")
    if a.compare:
        before = json.loads((EVIDENCE / f"counts_{a.compare}.json").read_text(encoding="utf-8"))
        print(f"{'table':32s} {'before':>10s} {'now':>10s}  identical")
        for k, v in now.items():
            print(f"{k:32s} {str(before.get(k, '-')):>10} {str(v):>10}  {'yes' if before.get(k) == v else 'NO (audit log)' if k in ('ops.dq_results', 'ops.drift_report') else 'NO'}")
    else:
        for k, v in now.items():
            print(f"{k:32s} {'(no table)' if v is None else v:>10}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
