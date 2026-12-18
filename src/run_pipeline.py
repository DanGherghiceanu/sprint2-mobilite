"""
run_pipeline.py — the orchestrator. One command, idempotent, re-runnable for any month.

  python -m src.run_pipeline --sample                 # process every file in data/bronze/bixi + weather JSON on disk
  python -m src.run_pipeline --season 2023            # process the raw files whose name contains 2023, fetch weather Apr–Nov 2023
  python -m src.run_pipeline --season 2024 --month 6  # one month of weather + the 2024 file(s)
  python -m src.run_pipeline --drift 2021 2023        # drift report only
  python -m src.run_pipeline --file data/bronze/_fake/OD_2024_unknown_format.csv --skip-weather   # one file (gated-failure demo)
  python -m src.run_pipeline --from-gcs --sample      # Cloud Run: copy bronze from gs://$GCS_BUCKET/bronze first
  python -m src.run_pipeline --from-gcs --last-month  # the monthly schedule: previous month, computed at run time

Steps: bronze (register + weather) → silver (transform, validate, parquet) → gold (marts) → drift.
Exit code 1 on a hard failure (schema drift, quality gate) so a scheduler can alert.
"""
from __future__ import annotations

import argparse
import sys
import time
import traceback
from pathlib import Path

from . import config
from .bronze import fetch_weather, load_weather_file, log_run
from .silver import process_rides_file, process_weather, QualityGateError
from .gold import load_gold
from .drift import drift_report
from .schema_registry import SchemaDriftError


def find_station_file(rides_file: Path) -> Path | None:
    """Pre-2022 files come with a Stations_<year>.csv next to them."""
    year = next((y for y in range(2014, 2022) if str(y) in rides_file.name), None)
    if year is None:
        return None
    for cand in sorted(rides_file.parent.glob("*.csv")):
        if "tation" in cand.name.lower() and str(year) in cand.name:
            return cand
    return None


def rides_files(season: int | None) -> list[Path]:
    """--sample: only the sample files directly in data/bronze/bixi/ (real downloads live in bixi/<season>/).
    --season: the real files download_bixi put in bixi/<season>/ (and its subfolders)."""
    root = config.BRONZE / "bixi"
    if season is None:
        files = sorted(p for p in root.glob("*.csv") if "tation" not in p.name.lower())
    else:
        files = sorted(p for p in (root / str(season)).rglob("*.csv") if "tation" not in p.name.lower())
    return files


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true", help="process everything already in data/bronze (no network)")
    ap.add_argument("--season", type=int); ap.add_argument("--month", type=int)
    ap.add_argument("--drift", nargs=2, type=int, metavar=("REF", "CUR"))
    ap.add_argument("--skip-weather", action="store_true")
    ap.add_argument("--file", type=Path, help="process only this rides file (re-run one file, or the gated-failure demo)")
    ap.add_argument("--from-gcs", action="store_true", help="first copy bronze files from gs://$GCS_BUCKET/$GCS_PREFIX (Cloud Run)")
    ap.add_argument("--last-month", action="store_true", help="season/month = the previous calendar month in Montréal (for the scheduler)")
    a = ap.parse_args(argv)
    if a.last_month:                      # a scheduler can't compute dates in its arguments: the job does it
        import pandas as pd
        prev = pd.Timestamp.now(tz=config.TZ).tz_localize(None).to_period("M") - 1
        a.season, a.month = prev.year, prev.month
    t0 = time.time(); log_run("pipeline", "started", args={k: str(v) for k, v in vars(a).items()})
    try:
        if a.from_gcs:
            from .gcs_sync import sync_bronze_from_gcs
            sync_bronze_from_gcs()
        if a.drift and not (a.sample or a.season):
            print(drift_report(*a.drift).to_string(index=False)); return 0
        # ---- bronze: weather
        if not a.skip_weather:
            if a.sample:
                for f in sorted((config.BRONZE / "weather").glob("*.json")):
                    d = load_weather_file(f); process_weather(d["year"], d["month"])
            else:
                months = [a.month] if a.month else config.SEASON_MONTHS
                for m in months:
                    d = fetch_weather(a.season, m); process_weather(d["year"], d["month"])
        # ---- bronze → silver: rides
        files = [a.file] if a.file else rides_files(None if a.sample else a.season)
        if not files:
            print("no rides files found in data/bronze/bixi — run src/download_bixi.py or src/make_sample_data.py"); return 1
        for f in files:
            res = process_rides_file(f, find_station_file(f))
            print(f"silver ← {f.name} [{res['schema_era']}] {res['rows_in']:,} → {res['rows_out']:,} rows; warnings: {res['warnings'] or 'none'}")
        # ---- gold
        counts = load_gold([a.season] if a.season else None); print("gold:", counts)
        # ---- drift
        if a.drift:
            print(drift_report(*a.drift).to_string(index=False))
        log_run("pipeline", "ok", seconds=round(time.time() - t0, 1)); print(f"done in {time.time()-t0:.1f}s")
        print("EXIT 0 — pipeline ok")
        return 0
    except (SchemaDriftError, QualityGateError) as exc:
        # a GATE stopped the run: expected behaviour on bad data -> exit 1 so the scheduler / Cloud Run marks it failed
        log_run("pipeline", "failed", error=str(exc)); print("PIPELINE STOPPED:", exc); print("EXIT 1 — stopped by a gate")
        return 1
    except Exception as exc:  # noqa: BLE001
        log_run("pipeline", "failed", error=repr(exc)); traceback.print_exc(); print("EXIT 1 — unexpected error")
        return 1


if __name__ == "__main__":
    sys.exit(main())
