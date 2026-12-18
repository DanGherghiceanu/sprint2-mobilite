"""
gold.py — silver → gold marts in PostgreSQL (Neon) or SQLite fallback.

Marts (one row per …):
  gold.daily_rides      date            rides, median/mean duration, member share (NULL when the era has no flag),
                                        weather of the day (mean temp, total precip), weekday flag
  gold.hourly_profile   season × hour   share of rides starting at that hour
  gold.station_day      station × date  departures, arrivals (keyed by code: or name: key)
  gold.weather_daily    date            mean/min/max temp, precipitation, rainy-day flag
  ops.schema_registry   file            era, columns, rows in/out (from the manifest)
  ops.dq_results        run × file      cleaning log + warnings
  ops.pipeline_runs     step            status log

Loading is idempotent: every load deletes the partition (season/month) it is about to write.
"""
from __future__ import annotations

import json

import pandas as pd
from sqlalchemy import text

from . import config
from .silver import read_silver_weather, silver_partitions
from .storage import gold_engine, qualify, bronze_db
from . import storage
from .bronze import log_run


def _delete_insert(df: pd.DataFrame, table: str, key_cols: list[str]) -> int:
    """Delete rows whose key values appear in df, then append df. Works on Postgres and SQLite."""
    eng = gold_engine(); t = qualify(table)
    if df.empty:
        return 0
    with eng.begin() as con:
        try:
            keys = df[key_cols].drop_duplicates()
            for _, row in keys.iterrows():
                cond = " AND ".join(f"{c} = :{c}" for c in key_cols)
                con.execute(text(f"DELETE FROM {t} WHERE {cond}"), {c: (row[c].item() if hasattr(row[c], 'item') else row[c]) for c in key_cols})
        except Exception:  # the table may not exist yet on SQLite (no schema.sql there); on Postgres, never hide it
            if not storage.IS_SQLITE:
                raise
    df.to_sql(t.split(".")[-1], eng, schema=(None if "." not in t else t.split(".")[0]), if_exists="append", index=False, method="multi", chunksize=5000)
    return len(df)


def build_daily_rides(rides: pd.DataFrame, weather: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = r["start_ts"].dt.tz_convert(config.TZ).dt.date
    g = r.groupby("date").agg(rides=("ride_id", "count"), mean_duration_min=("duration_sec", lambda s: s.mean() / 60),
                              median_duration_min=("duration_sec", lambda s: s.median() / 60),
                              member_share=("is_member", "mean"), schema_era=("schema_era", "first")).reset_index()
    g["date"] = pd.to_datetime(g["date"]); g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    g["is_weekend"] = g["date"].dt.weekday >= 5
    if not weather.empty:
        w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
        wd = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_max_c=("temp_c", "max"), precip_mm=("precip_mm", "sum")).reset_index()
        g = g.merge(wd, on="date", how="left")
    else:
        g["temp_mean_c"] = g["temp_max_c"] = g["precip_mm"] = None
    return g[["date", "season", "month", "is_weekend", "rides", "mean_duration_min", "median_duration_min", "member_share", "temp_mean_c", "temp_max_c", "precip_mm", "schema_era"]]


def build_hourly_profile(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["hour"] = r["start_ts"].dt.tz_convert(config.TZ).dt.hour; r["season"] = r["season"].astype(int)
    g = r.groupby(["season", "hour"]).size().rename("rides").reset_index()
    g["share"] = g["rides"] / g.groupby("season")["rides"].transform("sum")
    return g


def build_station_day(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = pd.to_datetime(r["start_ts"].dt.tz_convert(config.TZ).dt.date)
    dep = r.groupby(["date", "start_station_key"]).size().rename("departures").reset_index().rename(columns={"start_station_key": "station_key"})
    arr = r.dropna(subset=["end_station_key"]).groupby(["date", "end_station_key"]).size().rename("arrivals").reset_index().rename(columns={"end_station_key": "station_key"})
    g = dep.merge(arr, on=["date", "station_key"], how="outer").fillna({"departures": 0, "arrivals": 0})
    g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g[["date", "season", "month", "station_key", "departures", "arrivals"]]


def build_weather_daily(weather: pd.DataFrame) -> pd.DataFrame:
    if weather.empty:
        return pd.DataFrame()
    w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
    g = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_min_c=("temp_c", "min"), temp_max_c=("temp_c", "max"),
                              precip_mm=("precip_mm", "sum"), snow_cm=("snow_cm", "sum"), wind_max_kmh=("wind_kmh", "max"),
                              hours_observed=("temp_c", "count")).reset_index()
    g["rainy_day"] = g["precip_mm"] >= 1.0; g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g


def load_gold(seasons: list[int] | None = None) -> dict:
    """Build and load the marts ONE MONTH AT A TIME (a real season does not fit in a laptop's memory at once).
    daily_rides and station_day are per (season, month): delete-insert that month. hourly_profile needs the whole
    season, so hour counts are accumulated month by month and the shares computed at the end."""
    from .apply_schema import ensure_schema
    ensure_schema()                       # CREATE ... IF NOT EXISTS: re-creates gold/ops if they were dropped
    parts = silver_partitions(seasons); weather = read_silver_weather()
    if not parts:
        raise RuntimeError("no silver rides to load")
    counts = {"gold.daily_rides": 0, "gold.station_day": 0}
    hour_counts: dict[int, pd.Series] = {}
    cross_file_dups = 0
    for (season, month), files in parts.items():
        rides = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
        # the same ride can appear in two source files (overlapping extracts): keep one, count it
        dup = rides.duplicated("ride_id"); cross_file_dups += int(dup.sum()); rides = rides[~dup]
        counts["gold.daily_rides"] += _delete_insert(build_daily_rides(rides, weather), "gold.daily_rides", ["season", "month"])
        counts["gold.station_day"] += _delete_insert(build_station_day(rides), "gold.station_day", ["season", "month"])
        h = rides["start_ts"].dt.tz_convert(config.TZ).dt.hour.value_counts()
        hour_counts[season] = hour_counts.get(season, pd.Series(dtype="int64")).add(h, fill_value=0)
        del rides
    hp = pd.concat([pd.DataFrame({"season": s_, "hour": c.index.astype(int), "rides": c.values.astype(int)})
                    for s_, c in hour_counts.items()], ignore_index=True).sort_values(["season", "hour"])
    hp["share"] = hp["rides"] / hp.groupby("season")["rides"].transform("sum")
    counts["gold.hourly_profile"] = _delete_insert(hp, "gold.hourly_profile", ["season"])
    if cross_file_dups:
        bronze_db()["dq_results"].update_one({"stage": "silver_read", "seasons": seasons},
                                             {"$set": {"cross_file_duplicates_dropped": cross_file_dups,
                                                       "note": "same ride_id in two source files (overlapping extracts)"}}, upsert=True)
    wd = build_weather_daily(weather)
    if not wd.empty:
        counts["gold.weather_daily"] = _delete_insert(wd, "gold.weather_daily", ["season", "month"])
    # ops tables + hourly weather: MongoDB documents -> PostgreSQL rows, upserted with provenance (Step 6)
    from .mongo_to_pg import land_all
    landed = land_all()
    counts["gold.weather_hourly"] = landed["gold.weather_hourly"]["rows_upserted"]
    counts["ops.schema_registry"] = landed["ops.schema_registry"]
    counts["ops.dq_results"] = landed["ops.dq_results"]
    log_run("gold.load", "ok", **counts)
    return counts
