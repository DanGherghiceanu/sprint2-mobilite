# LIMITATIONS: what the marts cannot say, and why

This page is meant to be read **before** anyone uses a number from `gold.*`. Each item says what we can't answer, why (data or design), and what would fix it.
Figures come from the real-data run (2021, 2023, 2024: 29.6 M rides) unless marked as sample.

## 1. Questions the marts cannot answer

| Question | Why not | What would fix it |
|---|---|---|
| **Members vs occasional riders after 2021** | BIXI dropped the member flag in 2022. `member_share` is NULL for 2022+ (on purpose, never 0). Any member trend stops at 2021. | Ask BIXI for the flag (or a pass-type code) in the open files. |
| **Station-level trends across the 2022 break** | Before 2022 a station is an official code. From 2022 there is no station id, only a name (`name:<normalised>`). The two keys never match, so a station's 2021 and 2023 rows are two different stations in `gold.station_day` (station-mix PSI 2021→2023 = 1.77, "major", purely because the keys changed). | A stable `station_id` in every file (BIXI's GBFS feed has one). Until then, a manual name ↔ code crosswalk. |
| **The same station under two names (2022+)** | We normalise case, accents and spaces, but a renamed station ("X / Y" → "Y / X") or a typo stays two keys. Our sample planted 8 % name variants. Normalisation catches the formatting ones, not the renames. | Station id (above). |
| **E-bike vs mechanical bike** | Not in the data. On the real files, 2023→2024 shows **no** behaviour change (median 10.6 → 10.4 min, PSI 0.0006; peak hour 17 both years), so we can't see e-bike growth either way. | Bike type / e-bike flag per ride. |
| **Demand that was not served** | We only see rides that happened. An empty or full dock (no bike, no free slot) produces no row. Low counts at a station may be a supply problem, not low demand. | Dock capacity and station status history (available bikes/docks over time, GBFS `station_status`). |
| **Distance, route, trip purpose** | Only start/end station and times are published. Duration is not distance (a round trip to the same station has a long duration and zero displacement). | Not available in open data. Purpose would need a survey. |
| **Where never-docked bikes ended up** | Rides with no end station (0.56 % in 2023, 0.55 % in 2024; 0 in 2021, where every ride has a code) count as departures but not as arrivals in `station_day`. Departures and arrivals don't balance. | Operational data from BIXI (lost/stolen, re-balanced). |
| **Off-season (Dec–Mar)** | We process April–November so every season covers the same months. Real 2024 has 370,681 winter rides (2.8 % of 13.3 M) that are counted (`outside_season_months`) and left out. | Extend `SEASON_MONTHS` if BIXI publishes winter rides. |

## 2. Limits of what we built

- **No native ride id.** `ride_id` is an md5 of (start time, end time, start key, end key). Two genuinely different rides with identical values
  would be merged as "duplicates". With second-level timestamps this is rare but not impossible. Re-exports are caught (7.4 % in the 2024 sample).
- **One weather point for the island.** Open-Meteo at 45.51, -73.59 is a model (reanalysis), not a station measurement, and it is the same for every
  borough. A storm over the West Island and sun downtown look identical. Rain-vs-rides relationships are at city level only.
- **Daylight saving hour.** The repeated 01:00 on the first Sunday of November is dropped (`ambiguous="NaT"`), one hour per season: real 2021 weather has 5,855 hours = 244 days × 24 − 1.
- **Coordinates outside Montréal are nulled, not repaired.** The ride stays, its position is lost: 9,616 starts in 2021, 45,171 in 2023, 1 in 2024.
- **Rides with no start station are dropped** (3,835 in 2023, 1,222 in 2024). Our sample never had this; the pandera gate stopped the first real 2023 run on it, and we added a counted cleaning rule.
- **The monthly schedule is a demonstration.** BIXI publishes a season's file after the season, not every month. `--last-month` with real data
  would find no file most months and exit 1. The scheduled jobs run `--sample` so that the schedule is visible. In production the schedule should follow
  BIXI's publication (or use the GBFS live feed).
- **Path A has no alert.** A failed cron run is only in `logs/runs.log` on the VM. A stopped VM runs nothing and records nothing.
  Path B *can* alert (Cloud Monitoring policy on failed executions). We designed it but did not create the policy.
- **Drift thresholds are conventions.** PSI 0.10 / 0.25 come from credit-risk practice, not from BIXI data. KS p-values are ~0 at this volume and don't decide anything.
- **Memory and time.** Everything runs month by month (silver, gold, drift sample), so a 13 M-ride season runs on a 7.7 GB laptop: 2021 in 2 min, 2023 in 6 min, 2024 in 7 min. Drift uses a 200,000-ride random sample per season (volume uses every ride).
- **Negative result: the roadmap's 2023→2024 drift is not in the real data.** The course material describes 2024 as shorter rides (−24 %) and a later evening peak. That shift exists in the sample data (ours reproduces it: PSI 0.20 / 0.11), but on the real files every 2023→2024 PSI is below 0.01. We report what the real data shows.
- **Sample data is our own replica.** The instructor's sample was not distributed. `src/make_sample_data.py` reproduces the three real formats and plants known defects
  (`docs/sample_data_truth.json`). Numbers in the notebook sections 1–6 are synthetic. Real numbers are in the real-data section.
- **Security during the sprint.** Atlas accepts connections from `0.0.0.0/0` (needed for Cloud Run without a fixed IP). To remove after grading, or to replace with a VPC connector + static egress IP.

## 3. Data to ask BIXI / the City for (priority order)

1. **A native ride id** (deduplication without guessing).
2. **A stable station id on every 2022+ row**, plus a station history file (opened, moved, renamed, capacity).
3. **Bike type / e-bike flag** (explains the 2024 behaviour change).
4. **Member / occasional flag (or pass type)**, to restore the member KPI.
5. **Station status history** (bikes and docks available over time), to separate demand from supply.

## 4. What we would monitor next

- Rides per day vs the same weekday last year (volume level), with an alert outside ±30 %.
- Share of 2022+ name keys that don't match the known station list (new or renamed stations).
- Monthly PSI on duration and hour of day against the previous season, written to `ops.drift_report`.
- Freshness: days since the last new file in the bucket.
- The non-null share of every key column (a KPI continuity break like `is_member` appears as a drop to 0 %).
