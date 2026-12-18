# Design decisions (Sprint 2)

Diagram: [`docs/architecture/architecture_mobilite.svg`](architecture/architecture_mobilite.svg).
Each decision says what we chose, the alternative we **rejected**, and why. The evidence is in the notebook and `docs/deploy_evidence/`.

## 1. Rides live in parquet (silver) and only aggregates go to PostgreSQL. MongoDB holds no rides.
**Chosen:** raw files stay as files (bucket + `data/bronze/`), cleaned rides go to partitioned parquet
`season=YYYY/month=MM/<source>.parquet`, and Neon holds only the marts (`gold.*`) and the audit tables (`ops.*`).
MongoDB holds what is naturally a document: the file manifest, the weather API JSON as received, the run log and the DQ results.

**Rejected: rides in MongoDB (or in Neon).** A real season is 5 to 13 million flat, identical-shaped rows. That's a table, not documents.
In Mongo every row would repeat its field names, Atlas M0 has 512 MB, and every analysis is a full scan.
In Neon free tier (0.5 GB) one season of rides would not fit next to the marts. Parquet is columnar and compressed, and a re-run rewrites only one source's files.
The marts are what people actually query (daily totals, hourly profile, station-day), and they're small.

## 2. An unknown file header stops the run. We don't skip the file, and we don't guess.
**Chosen:** `detect_era()` fingerprints the header. If it matches none of era_a / era_b / era_c it raises `SchemaDriftError`,
the manifest records the file as `UNKNOWN` (so the error repeats on every run until someone registers a new era), and the job exits 1.

**Rejected: skip the file and continue, or map it by position.** Skipping produces a month that *looks* complete but isn't.
Nobody notices until the totals are wrong. Mapping by position or name similarity produces plausible wrong numbers, which is worse than none.
A stopped run is loud: exit 1 → red execution in Cloud Run → alert. This is the failure we show on both deployment paths.

## 3. Marts are loaded with delete-insert by (season, month). Documents land with upsert on a natural key.
**Chosen:** before writing a month, `DELETE` that (season, month) from each mart, then insert. Mongo → Postgres landing
(`weather_raw ⇒ gold.weather_hourly`, `file_manifest ⇒ ops.schema_registry`, `dq_results ⇒ ops.dq_results`) uses
`INSERT … ON CONFLICT (key) DO UPDATE`, keyed by `ts`, `sha256` and `source_doc_id`.

**Rejected: append-only (counts double on every re-run), and upsert for the marts.** An upsert keeps rows that should disappear:
if a cleaning fix removes a station-day, the old row stays forever. Delete-insert makes the month exactly what the current
silver says. For the landed documents the key is natural and stable (one hour, one file hash, one Mongo `_id`), so upsert is right there.
Proof: second run ⇒ identical counts on the laptop, in Docker, on the VM and in Cloud Run (`src/report_counts.py --compare`).

## 4. From 2022, a station is identified by its normalised name, not by a code.
**Chosen:** era_c files have no station id, only `STARTSTATIONNAME` plus coordinates on every row. The key is
`name:` + the name lower-cased, accents removed and whitespace collapsed (`norm_name`), so "Métro Mont-Royal" and "metro  mont-royal" are one station.
Pre-2022 eras keep the official code (`code:6016`) joined from the Stations file (`Code` in 2014–2020, `pk` in 2021).

**Rejected: match era_c rows to the old codes by nearest coordinates.** The coordinates vary from row to row, stations moved
and were added, and a nearest-neighbour match would silently attach rides to the wrong station. A wrong match looks exactly like a right one.
**Consequence (stated in LIMITATIONS.md):** station keys don't match across the 2022 break, so station-level trends across 2021→2023 are not comparable.

## 5. `member_share` is NULL after 2021, never 0. Drift is reported, not "fixed".
**Chosen:** from 2022 BIXI no longer publishes the member flag. The adapter writes `is_member = NaN`, the mart computes
`member_share = NULL` where every value is missing, and the drift report flags a **KPI continuity break** (non-null share 100 % → 0 %).
Distribution drift uses PSI with stated thresholds (< 0.10 stable, 0.10–0.25 moderate, > 0.25 major). KS is shown but doesn't decide, because with millions of rides every p-value is ~0.

**Rejected: 0, or imputing the share from 2021.** A 0 says "no members rode", which is false. An imputed value is a model presented as a measurement.
NULL says "unknown", and the report says who has to decide how to present it (the analyst), and what to ask BIXI for (the flag).

---

### Other choices, briefly
- **Time zones:** era_a/b strings are local and are localised to America/Toronto. era_c epoch ms are UTC, converted with `utc=True` then `tz_convert`. Everything is stored tz-aware. The DST fall-back hour is dropped (`ambiguous="NaT"`) and counted.
- **Weather arrays:** equal length is asserted before zipping (`QualityGateError` otherwise). One missing hour would shift every later value.
- **Bronze in the cloud:** the bucket is the durable bronze zone. The job copies it to its ephemeral disk at start (`--from-gcs`).
  We rejected `gcsfuse` (more moving parts for a monthly batch) and downloading from bixi.com at run time (the page layout and URLs change, and it makes the job depend on a third-party site at 06:15).
- **Secrets:** Secret Manager on both paths, read at run time by the service account `mobilite-etl`. On the VM, too, we rejected a `.env` with `chmod 600`, so that no secret sits on a disk.
- **Production path:** Path B (Cloud Run Job + Scheduler). See the comparison in `docs/deploy_evidence/DEPLOYMENT_COMPARISON.md`.
