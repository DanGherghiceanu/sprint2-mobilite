"""
reset.py — wipe everything the pipeline produced, to re-run from scratch. Credentials (.env) are not touched.

  python -m src.reset --yes

What it removes:
  MongoDB (database MONGO_DB): file_manifest, weather_raw, pipeline_runs, dq_results, drift_reports
  PostgreSQL: DROP SCHEMA gold, ops CASCADE, then re-creates them from sql/schema.sql (empty tables)
  Local files: data/silver/, the SAMPLE files in data/bronze/bixi/*.csv and data/bronze/weather/*.json,
               data/bronze/_fake/, the JSONL / SQLite fallbacks, data/logs/
What it keeps:  .env, the code, and real downloads in data/bronze/bixi/<season>/ (they are large).
"""
from __future__ import annotations

import argparse
import shutil

from sqlalchemy import text

from . import config, storage
from .storage import bronze_db, gold_engine

COLLECTIONS = ["file_manifest", "weather_raw", "pipeline_runs", "dq_results", "drift_reports"]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(); ap.add_argument("--yes", action="store_true", help="really delete")
    if not ap.parse_args(argv).yes:
        print(__doc__); print("Nothing deleted. Add --yes to confirm."); return 1
    db = bronze_db()
    if config.MONGODB_URI and not hasattr(db, "drop_collection"):
        print("WARNING: MONGODB_URI is set but Atlas is unreachable — Atlas was NOT reset (only the local fallback).")
    for c in COLLECTIONS:
        if hasattr(db, "drop_collection"):
            db.drop_collection(c)
        print(f"mongo: dropped {c}")
    eng = gold_engine()
    if config.DATABASE_URL and storage.IS_SQLITE:
        print("WARNING: DATABASE_URL is set but Neon is unreachable — Neon was NOT reset (only local SQLite).")
    if not storage.IS_SQLITE:
        with eng.begin() as c:
            c.execute(text("DROP SCHEMA IF EXISTS gold CASCADE")); c.execute(text("DROP SCHEMA IF EXISTS ops CASCADE"))
        print("postgres: dropped schemas gold, ops")
        from .apply_schema import main as apply
        apply()
    for p in [config.SILVER, config.BRONZE / "_fake", config.BRONZE / "_mongo_fallback", config.LOGS]:
        shutil.rmtree(p, ignore_errors=True)
    for f in list((config.BRONZE / "bixi").glob("*.csv")) + list((config.BRONZE / "weather").glob("*.json")) + [config.GOLD_SQLITE]:
        f.unlink(missing_ok=True)
    for p in (config.BRONZE / "bixi", config.BRONZE / "weather", config.SILVER / "rides", config.SILVER / "weather", config.LOGS):
        p.mkdir(parents=True, exist_ok=True)
    print("local: removed silver parquet, sample files, fallbacks, logs (real downloads in data/bronze/bixi/<season>/ kept)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
