"""
mongo_to_pg.py — Step 6: MongoDB documents -> PostgreSQL rows, following the roadmap's seven steps.

  weather_raw   (one document = one month)  -> gold.weather_hourly   grain: 1 row per hour   key: ts       upsert
  file_manifest (one document = one file)   -> ops.schema_registry   grain: 1 row per file   key: sha256   upsert
  dq_results    (one document = one result) -> ops.dq_results        grain: 1 row per result key: doc _id  upsert

The seven steps, and where each one happens below:
  1 grain        the comments above
  2 inventory    scalars -> columns; nested objects / lists -> JSON text; parallel arrays -> rows
  3 flatten      cleaning_log, warnings, partitions, columns are kept whole as JSON text (they vary per document)
  4 explode      weather: zip time[] with every variable array, AFTER asserting equal lengths
  5 type         ts -> TIMESTAMPTZ (local America/Toronto, decided explicitly); numbers -> DOUBLE; NULL stays NULL
  6 key + load   INSERT ... ON CONFLICT (key) DO UPDATE  — re-running changes nothing; never a blind append
  7 provenance   source_doc_id = the Mongo _id on every row, loaded_at = when we loaded it

    python -m src.mongo_to_pg        # land all three collections, print row counts
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import pandas as pd
from sqlalchemy import text

from . import config, storage
from .storage import bronze_db, gold_engine, qualify

WEATHER_VARS = ["temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m", "relative_humidity_2m"]
MANIFEST_COLS = ["file_name", "path", "kind", "sha256", "size_bytes", "columns", "schema_era", "registered_at",
                 "processed", "rows_in", "rows_out", "processed_at"]
DQ_COLS = ["stage", "file", "schema_era", "rows_in", "rows_out", "cleaning_log", "warnings", "partitions",
           "year", "month", "partition", "seasons", "cross_file_duplicates_dropped", "note"]
JSON_FIELDS = {"columns", "cleaning_log", "warnings", "partitions", "seasons"}


class DocumentShapeError(Exception):
    """A document cannot be turned into rows safely (e.g. parallel arrays of unequal length)."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sqlite_tables() -> None:
    """The local SQLite fallback has no schema.sql: create the same tables with the same keys."""
    with gold_engine().begin() as c:
        c.execute(text("CREATE TABLE IF NOT EXISTS gold_weather_hourly (ts TEXT PRIMARY KEY, " +
                       ", ".join(f"{v} REAL" for v in WEATHER_VARS) + ", source_doc_id TEXT NOT NULL, loaded_at TEXT)"))
        c.execute(text("CREATE TABLE IF NOT EXISTS ops_schema_registry (" + ", ".join(f"{k} TEXT" for k in MANIFEST_COLS) +
                       ", source_doc_id TEXT, loaded_at TEXT)"))
        c.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ux_schema_registry_sha256 ON ops_schema_registry (sha256)"))
        c.execute(text("CREATE TABLE IF NOT EXISTS ops_dq_results (" + ", ".join(f"{k} TEXT" for k in DQ_COLS) +
                       ", source_doc_id TEXT, loaded_at TEXT)"))
        c.execute(text("CREATE UNIQUE INDEX IF NOT EXISTS ux_dq_results_doc ON ops_dq_results (source_doc_id)"))


def _upsert(table: str, rows: list[dict], key: str) -> int:
    """INSERT ... ON CONFLICT (key) DO UPDATE — the same SQL works on PostgreSQL and SQLite."""
    if not rows:
        return 0
    cols = list(rows[0])
    sql = (f"INSERT INTO {qualify(table)} ({', '.join(cols)}) VALUES ({', '.join(':' + c for c in cols)}) "
           f"ON CONFLICT ({key}) DO UPDATE SET " + ", ".join(f"{c} = excluded.{c}" for c in cols if c != key))
    with gold_engine().begin() as c:
        c.execute(text(sql), rows)          # executemany
    return len(rows)


def weather_rows(doc: dict) -> tuple[list[dict], dict]:
    """One weather_raw document (a month) -> one row per hour. Steps 4, 5 and 7."""
    h = doc["payload"]["hourly"]
    lengths = {k: len(v) for k, v in h.items()}
    if len(set(lengths.values())) != 1:                       # trap 1: zipping unequal arrays misaligns every later hour
        raise DocumentShapeError(f"weather_raw {doc.get('year')}-{doc.get('month')}: arrays of unequal length {lengths}")
    df = pd.DataFrame({"ts": pd.to_datetime(h["time"]), **{v: h.get(v) for v in WEATHER_VARS}})
    # trap 2: timezone decided explicitly — we asked Open-Meteo for timezone=America/Toronto, so strings are local
    df["ts"] = df["ts"].dt.tz_localize(config.TZ, ambiguous="NaT", nonexistent="NaT")
    stats = {"hours_in_doc": len(df), "ambiguous_or_missing_ts": int(df["ts"].isna().sum())}
    df = df.dropna(subset=["ts"])
    stats["duplicate_hours_in_doc"] = int(df.duplicated("ts").sum())      # trap 4: re-fetch overlap inside a document
    df = df.drop_duplicates("ts", keep="last")
    df = df.astype({v: "float64" for v in WEATHER_VARS})
    df = df.astype(object).where(df.notna(), None)                         # trap 3: missing stays NULL, never 0
    df["ts"] = df["ts"].map(lambda t: t.isoformat())
    df["source_doc_id"] = str(doc["_id"])                                  # trap 5: keep the link to the document
    df["loaded_at"] = _now()
    return df.to_dict("records"), stats


def land_weather() -> dict:
    total, stats = 0, {"documents": 0, "ambiguous_or_missing_ts": 0, "duplicate_hours_in_doc": 0}
    for doc in bronze_db()["weather_raw"].find({}):
        rows, s = weather_rows(doc)
        total += _upsert("gold.weather_hourly", rows, "ts")
        stats["documents"] += 1
        stats["ambiguous_or_missing_ts"] += s["ambiguous_or_missing_ts"]; stats["duplicate_hours_in_doc"] += s["duplicate_hours_in_doc"]
    return {"rows_upserted": total, **stats}


def _flat(doc: dict, cols: list[str]) -> dict:
    """Pick the known fields; lists/objects -> JSON text; missing field -> NULL (not 0, not '')."""
    row = {}
    for c in cols:
        v = doc.get(c)
        if c in JSON_FIELDS and v is not None:
            v = json.dumps(v, default=str, ensure_ascii=False)
        elif isinstance(v, float) and pd.isna(v):
            v = None
        row[c] = v
    row["source_doc_id"] = str(doc["_id"]); row["loaded_at"] = _now()
    return row


def land_manifest() -> int:
    return _upsert("ops.schema_registry", [_flat(d, MANIFEST_COLS) for d in bronze_db()["file_manifest"].find({})], "sha256")


def land_dq_results() -> int:
    return _upsert("ops.dq_results", [_flat(d, DQ_COLS) for d in bronze_db()["dq_results"].find({})], "source_doc_id")


def land_all() -> dict:
    gold_engine()
    if storage.IS_SQLITE:
        _sqlite_tables()
    return {"gold.weather_hourly": land_weather(), "ops.schema_registry": land_manifest(), "ops.dq_results": land_dq_results()}


def counts() -> dict:
    with gold_engine().connect() as c:
        return {t: c.execute(text(f"SELECT COUNT(*) FROM {qualify(t)}")).scalar()
                for t in ("gold.weather_hourly", "ops.schema_registry", "ops.dq_results")}


if __name__ == "__main__":
    print(land_all())
    print("row counts:", counts())
