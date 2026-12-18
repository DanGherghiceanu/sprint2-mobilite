# Mobilité Montréal: BIXI + weather data platform
**One-page summary for the Director of Mobility** · Sprint 2 · December 2026

### What the platform delivers every month
A scheduled job collects the BIXI trip files and the hourly weather for Montréal, checks them, and publishes four ready-to-use tables:
**rides per day** (with that day's temperature and rain), **rides per hour of the day** for each season, **departures and arrivals per station per day**, and **daily weather**.
The same numbers come out every time the job is run. Re-running it never double-counts.
Real data loaded: seasons **2021, 2023 and 2024**, **29.6 million rides** (5.5 M, 11.4 M and 12.7 M, April–November), up to **1,065 stations** in 2024.

### What it watches, so you don't have to
- **The file format.** BIXI has changed its file format twice (2021 and 2022). If a file arrives in a format the platform doesn't know, the job **stops and raises an alert** instead of publishing wrong numbers.
- **Data quality.** Impossible trips, duplicates, wrong coordinates and missing end stations are fixed or removed, and **every fix is counted** in an audit log.
  Unusual levels (for example more than 5 % duplicates) are flagged but don't stop the job.
- **Changes in behaviour.** Each season is compared with the previous one. Between 2021 and 2023 daily ridership **doubled** (≈ 24,800 → 49,100 rides/day) while trip length and timing stayed the same; 2024 grew another 6 % (≈ 51,900/day), with no change in behaviour.
  The report says who should act: the data team for format changes, the analysts for behaviour changes.

### What it cannot yet answer
- **Members vs occasional riders after 2021.** BIXI stopped publishing that information in 2022. The figure is shown as *unknown*, never as zero.
- **Station trends across 2021 → 2022+.** Newer files identify stations by name only, so a station's old and new history can't be joined reliably.
- **E-bike use, and demand at stations that were empty or full.** Neither the bike type nor station availability is published.

### Data to request from BIXI
1. A **trip identifier** on each ride.
2. A **station identifier** on every ride since 2022, with a station history (openings, moves, capacity).
3. The **bike type** (e-bike or mechanical) on each ride.
4. The **member / occasional** flag, to restore that indicator.

### How it runs, and what it costs
The job runs on Google Cloud on the 1st of each month at 06:15 (Montréal time). It runs only when scheduled, about a minute of computing, and costs close to nothing between runs.
A failed run shows in red in the console and can e-mail the data team. Passwords are kept in Google's secret store, never in code.
The trip and weather data contain **no personal information** (Québec Law 25). Data: BIXI Montréal and Open-Meteo, both under CC BY 4.0.
