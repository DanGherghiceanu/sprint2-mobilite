"""
make_sample_data.py — OUR OWN offline replica of the BIXI + Open-Meteo sources, with planted defects.

Why this file exists: the course package was supposed to ship the sample data, but it did not. This
generator rebuilds a small, seeded (reproducible) replica in the three real BIXI formats, so the lab,
the tests and the checkpoint demo run offline in about a minute. Every defect listed in the brief is
planted on purpose, and the exact number planted is written to docs/sample_data_truth.json so the
cleaning log can be checked against it.

    python -m src.make_sample_data            # writes data/bronze/bixi/*.csv and data/bronze/weather/*.json

IMPORTANT: the weather values are SYNTHETIC (a seasonal curve plus noise), not real Open-Meteo data.
They only reproduce the JSON shape and its defects. Real weather comes from bronze.fetch_weather.

Files written (data/bronze/bixi/):
  OD_2019_04-06.csv       era_a  local-time strings, station codes, duration_sec, is_member
  OD_2019_06-11.csv       era_a  overlaps the previous extract on June (duplicate rides across files)
  Stations_2019.csv       era_a  station file with a capitalised 'Code' header; one station has lat/lon swapped
  OD_2021.csv             era_b  emplacement_pk_* columns; rides ending before they start; 3-day outage gap
  Stations_2021.csv       era_b  station file keyed by 'pk'
  DonneesOuvertes2023.csv era_c  epoch-ms UTC, names + coordinates on every row, no duration, no member flag
  DonneesOuvertes2024.csv era_c  + a re-export appended duplicate rows; shorter rides; evening peak 1 h later
  data/bronze/_fake/OD_2024_unknown_format.csv   a made-up header, to demonstrate SchemaDriftError (kept
                          outside bixi/ so the normal run does not pick it up)
"""
from __future__ import annotations

import json
from datetime import datetime, timezone

import numpy as np
import pandas as pd

from . import config

SEED = 977
RNG = np.random.default_rng(SEED)
BIXI = config.BRONZE / "bixi"
WEATHER = config.BRONZE / "weather"
FAKE = config.BRONZE / "_fake"

N_STATIONS = 120
VOLUME = {2019: 40_000, 2021: 50_000, 2023: 60_000, 2024: 64_000}
TRUTH: dict = {"generated_at": None, "seed": SEED, "note": "counts of defects planted by src/make_sample_data.py", "planted": {}}

STREETS = ["Mont-Royal", "Saint-Denis", "Rachel", "Laurier", "Saint-Laurent", "Sherbrooke", "Ontario", "Berri",
           "de Maisonneuve", "Sainte-Catherine", "Notre-Dame", "Saint-Urbain", "Clark", "Papineau", "Fullum",
           "Beaubien", "Jean-Talon", "Bélanger", "Masson", "Rivard", "Drolet", "Hôtel-de-Ville", "Côte-des-Neiges",
           "Atwater", "Guy", "Peel", "University", "Bleury", "Wellington", "Ste-Famille"]
BOROUGHS = ["Le Plateau-Mont-Royal", "Ville-Marie", "Rosemont - La Petite-Patrie", "Outremont", "Le Sud-Ouest", "Côte-des-Neiges - Notre-Dame-de-Grâce"]


# --------------------------------------------------------------------------- stations
def make_stations() -> pd.DataFrame:
    names, seen = [], set()
    while len(names) < N_STATIONS:
        a, b = RNG.choice(STREETS, 2, replace=False)
        n = f"{a} / {b}" if RNG.random() < 0.85 else f"Métro {a} ({a} / {b})"
        if n not in seen:
            seen.add(n); names.append(n)
    return pd.DataFrame({
        "code": np.arange(6001, 6001 + N_STATIONS),
        "name": names,
        "latitude": RNG.uniform(45.46, 45.56, N_STATIONS).round(6),
        "longitude": RNG.uniform(-73.65, -73.54, N_STATIONS).round(6),
        "borough": RNG.choice(BOROUGHS, N_STATIONS),
        "weight": RNG.pareto(1.5, N_STATIONS) + 1,      # a few busy stations, many quiet ones
    })


# --------------------------------------------------------------------------- rides (local wall-clock)
def make_rides(season: int, n: int, st: pd.DataFrame, median_min: float, evening_peak: int, skip_days=()) -> pd.DataFrame:
    days = pd.date_range(f"{season}-04-15", f"{season}-11-15", freq="D")
    days = days[~days.isin(pd.to_datetime(list(skip_days)))]
    # more rides in summer: weight days by a seasonal bump
    doy = days.day_of_year.values
    w = np.exp(-((doy - 200) / 60.0) ** 2) + 0.15
    day = RNG.choice(days.values, n, p=w / w.sum())
    # hour of day: morning peak 8 h, evening peak `evening_peak`, some midday/night
    comp = RNG.choice(3, n, p=[0.30, 0.45, 0.25])
    hour = np.where(comp == 0, RNG.normal(8, 1.0, n), np.where(comp == 1, RNG.normal(evening_peak, 1.6, n), RNG.uniform(0, 24, n)))
    secs = (np.clip(hour, 0, 23.999) * 3600).astype(int)
    start = pd.to_datetime(day) + pd.to_timedelta(secs, unit="s")
    dur = np.clip(RNG.lognormal(np.log(median_min * 60), 0.55, n), 61, 7_100).astype(int)
    p = (st["weight"] / st["weight"].sum()).values
    s_idx = RNG.choice(len(st), n, p=p); e_idx = RNG.choice(len(st), n, p=p)
    df = pd.DataFrame({"start": start, "end": start + pd.to_timedelta(dur, unit="s"), "dur": dur,
                       "s": s_idx, "e": e_idx, "member": (RNG.random(n) < 0.82).astype(int)})
    return df.sort_values("start").reset_index(drop=True)


def fmt_local(ts: pd.Series) -> pd.Series:
    return ts.dt.strftime("%Y-%m-%d %H:%M:%S")


def to_epoch_ms_utc(local: pd.Series) -> pd.Series:
    """Wall-clock Montréal time -> epoch ms UTC (what BIXI publishes from 2022)."""
    aware = local.dt.tz_localize(config.TZ, ambiguous="NaT", nonexistent="shift_forward")
    aware = aware.fillna(local.dt.tz_localize("UTC").dt.tz_convert(config.TZ))   # rare DST-ambiguous ride: keep it, any offset
    # unit-safe: pandas 3 may store seconds instead of nanoseconds, so never rely on astype("int64")
    return ((aware - pd.Timestamp("1970-01-01", tz="UTC")) // pd.Timedelta(milliseconds=1)).astype("int64")


# --------------------------------------------------------------------------- era writers
def write_era_a(st: pd.DataFrame) -> None:
    r = make_rides(2019, VOLUME[2019], st, median_min=12.5, evening_peak=17)
    out = pd.DataFrame({"start_date": fmt_local(r["start"]), "start_station_code": st["code"].values[r["s"]],
                        "end_date": fmt_local(r["end"]), "end_station_code": st["code"].values[r["e"]],
                        "duration_sec": r["dur"], "is_member": r["member"]})
    # defect: durations above two hours (BIXI's own files exclude them; an extract that did not)
    long_idx = RNG.choice(len(out), 120, replace=False)
    extra = RNG.integers(7_300, 20_000, len(long_idx))
    out.loc[long_idx, "duration_sec"] = extra
    out.loc[long_idx, "end_date"] = fmt_local(r.loc[long_idx, "start"] + pd.to_timedelta(extra, unit="s")).values
    TRUTH["planted"]["era_a_duration_over_2h"] = int(len(long_idx))
    # two monthly extracts that overlap on June: 500 June rides appear in both files
    month = r["start"].dt.month
    f1 = out[month <= 6]; f2 = out[month >= 7]
    june = out[month == 6]
    overlap = june.sample(500, random_state=SEED)
    f2 = pd.concat([overlap, f2]).reset_index(drop=True)
    TRUTH["planted"]["era_a_cross_file_duplicates"] = 500
    f1.to_csv(BIXI / "OD_2019_04-06.csv", index=False)
    f2.to_csv(BIXI / "OD_2019_06-11.csv", index=False)
    # station file: capitalised 'Code' header + one station with latitude/longitude swapped
    s = st[["code", "name", "latitude", "longitude"]].rename(columns={"code": "Code"}).copy()
    sw = int((st["weight"] - st["weight"].quantile(0.9)).abs().idxmin())   # a fairly busy station, so it shows
    lat, lon = float(s.at[sw, "latitude"]), float(s.at[sw, "longitude"])   # copy first: swapping in place aliases
    s.at[sw, "latitude"], s.at[sw, "longitude"] = lon, lat
    s.to_csv(BIXI / "Stations_2019.csv", index=False)
    TRUTH["planted"]["era_a_station_latlon_swapped"] = {"station_code": int(st.loc[sw, "code"]),
                                                       "rides_touching_it": int(((r["s"] == sw) | (r["e"] == sw)).sum())}
    TRUTH["planted"]["era_a_capitalised_Code_header"] = "Stations_2019.csv"


def write_era_b(st: pd.DataFrame) -> None:
    outage = pd.date_range("2021-07-12", "2021-07-14", freq="D")
    r = make_rides(2021, VOLUME[2021], st, median_min=13.0, evening_peak=17, skip_days=outage)
    st21 = st.assign(pk=np.arange(1, N_STATIONS + 1))
    out = pd.DataFrame({"start_date": fmt_local(r["start"]), "emplacement_pk_start": st21["pk"].values[r["s"]],
                        "end_date": fmt_local(r["end"]), "emplacement_pk_end": st21["pk"].values[r["e"]],
                        "duration_sec": r["dur"], "is_member": r["member"]})
    # defect: rides ending before they start (clock error at the dock)
    bad = RNG.choice(len(out), 300, replace=False)
    out.loc[bad, "end_date"] = fmt_local(r.loc[bad, "start"] - pd.to_timedelta(RNG.integers(60, 3_000, len(bad)), unit="s")).values
    out.loc[bad, "duration_sec"] = -RNG.integers(60, 3_000, len(bad))
    TRUTH["planted"]["era_b_end_before_start"] = 300
    TRUTH["planted"]["era_b_outage_gap_days"] = [d.strftime("%Y-%m-%d") for d in outage]
    out.to_csv(BIXI / "OD_2021.csv", index=False)
    st21[["pk", "name", "latitude", "longitude"]].to_csv(BIXI / "Stations_2021.csv", index=False)


def _variant(name: str, i: int) -> str:
    """Accent / case variants of the same station name, as found in the real 2022+ exports."""
    v = i % 3
    if v == 0:
        return name.upper()
    if v == 1:
        return name.replace("é", "e").replace("ô", "o").replace("É", "E")
    return name.lower()


def write_era_c(season: int, st: pd.DataFrame, median_min: float, evening_peak: int, reexport_share: float = 0.0) -> None:
    r = make_rides(season, VOLUME[season], st, median_min=median_min, evening_peak=evening_peak)
    s_name = st["name"].values[r["s"]].astype(object); e_name = st["name"].values[r["e"]].astype(object)
    out = pd.DataFrame({
        "STARTSTATIONNAME": s_name, "STARTSTATIONARRONDISSEMENT": st["borough"].values[r["s"]],
        "STARTSTATIONLATITUDE": st["latitude"].values[r["s"]], "STARTSTATIONLONGITUDE": st["longitude"].values[r["s"]],
        "ENDSTATIONNAME": e_name, "ENDSTATIONARRONDISSEMENT": st["borough"].values[r["e"]],
        "ENDSTATIONLATITUDE": st["latitude"].values[r["e"]], "ENDSTATIONLONGITUDE": st["longitude"].values[r["e"]],
        "STARTTIMEMS": to_epoch_ms_utc(r["start"]), "ENDTIMEMS": to_epoch_ms_utc(r["end"]),
    })
    p = TRUTH["planted"].setdefault(f"era_c_{season}", {})
    # defect: accent / case variants of station names (8 % of start names)
    var = RNG.choice(len(out), int(0.08 * len(out)), replace=False)
    out.loc[var, "STARTSTATIONNAME"] = [_variant(n, i) for i, n in enumerate(out.loc[var, "STARTSTATIONNAME"])]
    p["station_name_variants"] = int(len(var))
    # defect: rides at coordinates (0, 0)
    zero = RNG.choice(len(out), 150, replace=False)
    out.loc[zero, ["STARTSTATIONLATITUDE", "STARTSTATIONLONGITUDE"]] = 0.0
    p["start_coords_zero_zero"] = int(len(zero))
    # defect: ~2 % never docked (no end station, no end coordinates)
    nd = RNG.choice(len(out), int(0.023 * len(out)), replace=False)
    out.loc[nd, ["ENDSTATIONNAME", "ENDSTATIONARRONDISSEMENT"]] = None
    out.loc[nd, ["ENDSTATIONLATITUDE", "ENDSTATIONLONGITUDE"]] = np.nan
    p["missing_end_station"] = int(len(nd))
    # defect: a re-export appended duplicate rows at the end of the file
    if reexport_share:
        dup = out.sample(int(reexport_share * len(out)), random_state=SEED)
        out = pd.concat([out, dup], ignore_index=True)
        p["reexport_duplicate_rows"] = int(len(dup))
    p["member_flag"] = "absent (column does not exist from 2022)"
    out.to_csv(BIXI / f"DonneesOuvertes{season}.csv", index=False)


def write_fake() -> None:
    FAKE.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"ride_id": ["x1", "x2"], "started_at": ["2024-06-01T08:00:00Z"] * 2, "ended_at": ["2024-06-01T08:12:00Z"] * 2,
                  "start_station_id": [1, 2], "end_station_id": [3, 4], "rideable_type": ["electric_bike", "classic_bike"]}
                 ).to_csv(FAKE / "OD_2024_unknown_format.csv", index=False)
    TRUTH["planted"]["fake_unknown_header_file"] = "data/bronze/_fake/OD_2024_unknown_format.csv"


# --------------------------------------------------------------------------- weather (Open-Meteo shape)
def weather_month(year: int, month: int) -> dict:
    start = pd.Timestamp(f"{year}-{month:02d}-01")
    end = start + pd.offsets.MonthEnd(0) + pd.Timedelta(hours=23)
    # Montréal wall clock, including the repeated 01:00 on the night DST ends (25-hour day)
    utc = pd.date_range(start.tz_localize(config.TZ).tz_convert("UTC"), end.tz_localize(config.TZ).tz_convert("UTC"), freq="h")
    local = utc.tz_convert(config.TZ).tz_localize(None)
    n = len(local)
    doy = local.day_of_year.values; hr = local.hour.values
    temp = 6 + 16 * np.exp(-((doy - 200) / 75.0) ** 2) * 1.1 - 4 + 4 * np.sin((hr - 9) / 24 * 2 * np.pi) + RNG.normal(0, 1.8, n)
    rain = np.where(RNG.random(n) < 0.08, RNG.gamma(1.2, 1.1, n), 0.0)
    snow = np.where(temp < 0, rain * 0.7, 0.0); rain = np.where(temp < 0, 0.0, rain)
    hourly = {"time": [t.strftime("%Y-%m-%dT%H:%M") for t in local],
              "temperature_2m": temp.round(1).tolist(), "precipitation": (rain + snow).round(1).tolist(),
              "rain": rain.round(1).tolist(), "snowfall": snow.round(2).tolist(),
              "wind_speed_10m": np.clip(RNG.gamma(3, 4, n), 0, 80).round(1).tolist(),
              "relative_humidity_2m": np.clip(RNG.normal(68, 14, n), 15, 100).round(0).tolist()}
    return {"latitude": 45.51845, "longitude": -73.61069, "generationtime_ms": 0.05, "utc_offset_seconds": -14400 if 4 <= month <= 10 else -18000,
            "timezone": config.TZ, "timezone_abbreviation": "EDT" if 4 <= month <= 10 else "EST", "elevation": 226.0,
            "hourly_units": {"time": "iso8601", "temperature_2m": "°C", "precipitation": "mm", "rain": "mm", "snowfall": "cm",
                             "wind_speed_10m": "km/h", "relative_humidity_2m": "%"},
            "hourly": hourly, "_synthetic": "generated by src/make_sample_data.py, NOT real Open-Meteo data"}


def write_weather() -> None:
    tw = TRUTH["planted"].setdefault("weather", {})
    for year in VOLUME:
        for month in config.SEASON_MONTHS:
            d = weather_month(year, month); h = d["hourly"]
            if (year, month) == (2021, 7):                      # defect: six missing hours (removed from every array)
                drop = set(range(300, 306))
                for k in h:
                    h[k] = [v for i, v in enumerate(h[k]) if i not in drop]
                tw["missing_hours"] = {"month": "2021-07", "hours": 6}
            if (year, month) == (2023, 8):                      # defect: a 24-hour re-fetch overlap appended
                for k in h:
                    h[k] = h[k] + h[k][24 * 9: 24 * 10]
                tw["refetch_overlap"] = {"month": "2023-08", "duplicate_hours": 24}
            (WEATHER / f"open-meteo_{year}-{month:02d}.json").write_text(json.dumps(d), encoding="utf-8")
    tw["dst_fall_back"] = "November files contain the repeated 01:00 (25-hour day): 2019-11-03, 2021-11-07, 2023-11-05, 2024-11-03"
    tw["files"] = len(VOLUME) * len(config.SEASON_MONTHS)


def main() -> None:
    for p in (BIXI, WEATHER):
        p.mkdir(parents=True, exist_ok=True)
    st = make_stations()
    write_era_a(st)
    write_era_b(st)
    write_era_c(2023, st, median_min=13.5, evening_peak=17)
    write_era_c(2024, st, median_min=10.5, evening_peak=18, reexport_share=0.08)   # behaviour drift: shorter rides, later peak
    write_fake()
    write_weather()
    TRUTH["generated_at"] = datetime.now(timezone.utc).isoformat()
    TRUTH["planted"]["member_flag_disappears"] = "era_c (2023, 2024) has no is_member column"
    out = config.ROOT / "docs" / "sample_data_truth.json"
    out.write_text(json.dumps(TRUTH, indent=2, ensure_ascii=False), encoding="utf-8")
    files = sorted(BIXI.glob("*.csv"))
    print(f"wrote {len(files)} BIXI files, {len(list(WEATHER.glob('*.json')))} weather JSON, 1 fake file; truth -> {out.relative_to(config.ROOT)}")
    for f in files:
        print(f"  {f.name:28s} {f.stat().st_size/1e6:6.1f} MB")


if __name__ == "__main__":
    main()
